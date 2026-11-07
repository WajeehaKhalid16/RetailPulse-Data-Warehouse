"""
MESHJOIN and stream-buffer tests on tiny, controlled data (no MySQL).
The fake Master Data uses a page size of 2 or 3 ONLY inside these tests; the real program uses 500.
"""
import os
import sys
import threading
from collections import Counter
from datetime import datetime
from decimal import Decimal

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Mesh-Join"))
import config as cfg  # noqa: E402
import meshjoin as mj  # noqa: E402
from stream_buffer import ONLINE_LANE, PERIODIC_LANE, RECOVERED_LANE, StreamBuffer  # noqa: E402


# ------------------------------------------------------------------ test helpers
class FakePartitionSource:
    """Stands in for a master-data table on disk (tests only). Logs every partition read."""

    def __init__(self, rows, page_size):
        self.rows = sorted(rows, key=lambda r: r[0])
        self.page_size = page_size
        self.partition_count = -(-len(self.rows) // page_size)
        self.reads = []

    def read_partition(self, k):
        self.reads.append(k)
        return self.rows[k * self.page_size:(k + 1) * self.page_size]


def customer_rows(ids):
    return [(cid, "Male", "26-35", "Clerk", "A", "1", f"status-{cid}") for cid in ids]


def product_rows(ids):
    return [(pid, f"NAME-{pid}", "Toys", "SUP01", "Northwind Supplies") for pid in ids]


_seq = {"n": 0}


def rec(customer_id, product_id, mode=cfg.ONLINE, sid=None, qty=1, price="1.250"):
    _seq["n"] += 1
    n = sid or _seq["n"]
    online = mode == cfg.ONLINE
    return mj.SalesRecord(f"{'ON' if online else 'PE'}-{n}", f"T{n}", customer_id, product_id, qty,
                          Decimal(price), datetime(2011, 1, 1, 10, 0), mode,
                          cfg.PROCESSING_NEAR_REAL_TIME if online else cfg.PROCESSING_PERIODIC)


def lane_for(r):
    return ONLINE_LANE if r.sales_mode == cfg.ONLINE else PERIODIC_LANE


def make_join(cust_ids, prod_ids, cust_page=2, prod_page=2, chunk=2, capacity=1000):
    buf = StreamBuffer(capacity)
    cs = FakePartitionSource(customer_rows(cust_ids), cust_page)
    ps = FakePartitionSource(product_rows(prod_ids), prod_page)
    return buf, cs, ps, mj.MeshJoin(buf, cs, ps, chunk_size=chunk)


def feed(buf, records):
    for r in records:
        assert buf.put(r, lane_for(r))


# ------------------------------------------------------------------ worked example (3 customer / 2 product partitions)
def test_worked_example_round_by_round():
    # customer partitions: 0=[C1,C2] 1=[C3,C4] 2=[C5,C6]    product partitions: 0=[P1,P2] 1=[P3,P4]
    buf, cs, ps, join = make_join(["C1", "C2", "C3", "C4", "C5", "C6"], ["P1", "P2", "P3", "P4"])
    assert (join.pc, join.pp) == (3, 2)
    a1, a2 = rec("C5", "P1"), rec("C1", "P3")
    b1, b2 = rec("C2", "P4"), rec("C5", "P1")       # b2 shares BOTH keys with a1

    feed(buf, [a1, a2])
    r1 = join.step()                                 # round 1: chunk A arrives
    chunk_a = join.queue[0]
    assert (r1["customer_partition"], r1["product_partition"]) == (0, 0)
    assert chunk_a.customer_partitions_seen == [0] and chunk_a.product_partitions_seen == [0]
    assert a2.customer_matches == 1 and a1.product_matches == 1

    feed(buf, [b1, b2])
    r2 = join.step()                                 # round 2: chunk B arrives
    chunk_b = join.queue[1]
    assert (r2["customer_partition"], r2["product_partition"]) == (1, 1)
    assert chunk_b.arrival_round == 2
    assert chunk_b.customer_partitions_seen == [1]   # NOT credited for round 1's partition 0
    assert chunk_b.product_partitions_seen == [1]
    assert chunk_a.product_pass_done and not chunk_a.customer_pass_done
    assert all(r not in join.h_product.get(r.product_id) for r in chunk_a.records)  # A left H.product
    assert len(join.queue) == 2                      # A NOT released: customer pass unfinished

    r3 = join.step()                                 # round 3: no new records
    assert (r3["customer_partition"], r3["product_partition"]) == (2, 0)
    assert r3["new_records"] == 0 and r3["released_chunks"] == 1
    assert chunk_a.customer_partitions_seen == [0, 1, 2] and chunk_a.product_partitions_seen == [0, 1]
    assert chunk_a.released_round == 3
    assert a1.product_matches == 1                   # P1 scanned again in round 3, but A already left H.product
    assert b2.product_matches == 1 and b2.customer_matches == 1   # C5 matched a1 AND b2 in round 3
    assert chunk_b.product_partitions_seen == [1, 0] and chunk_b.product_pass_done
    # b1's customer id 'C2' lives in customer partition 0 ([C1, C2]); partition 2 is [C5, C6]
    assert [t[0] for t in join.disk_customer] == ["C5", "C6"]
    assert b1.customer_matches == 0 and b1.customer is None

    r4 = join.step()                                 # round 4
    assert (r4["customer_partition"], r4["product_partition"]) == (0, 1)
    assert [t[0] for t in join.disk_customer] == ["C1", "C2"]
    assert b1.customer_matches == 1                  # matched now, when partition 0 comes round again
    assert chunk_b.customer_partitions_seen == [1, 2, 0] and chunk_b.released_round == 4
    assert join.step() is None                       # nothing left: idle, nothing read
    out = join.take_completed()
    assert [r.source_record_id for r in out] == [a1.source_record_id, a2.source_record_id,
                                                 b1.source_record_id, b2.source_record_id]
    assert all(r.customer_matches == 1 and r.product_matches == 1 for r in out)
    assert cs.reads == [0, 1, 2, 0] and ps.reads == [0, 1, 0, 1]


# ------------------------------------------------------------------ exactly-once and lifecycle
def test_every_chunk_meets_every_partition_exactly_once():
    cust = [f"C{i:02d}" for i in range(7)]           # 7 customers, page 3 -> 3 partitions (last short)
    prod = [f"P{i:02d}" for i in range(5)]           # 5 products, page 3 -> 2 partitions (last short)
    buf, cs, ps, join = make_join(cust, prod, cust_page=3, prod_page=3, chunk=2)
    assert (join.pc, join.pp) == (3, 2)
    chunks = []
    for i in range(9):                               # a new chunk arrives in each of 9 rounds
        feed(buf, [rec(cust[i % 7], prod[i % 5]), rec(cust[(i + 3) % 7], prod[(i + 1) % 5])])
        join.step()
        chunks.append(join.queue[-1])
    join.drain()
    for c in chunks:
        assert sorted(c.customer_partitions_seen) == [0, 1, 2]       # each once, no repeats
        assert sorted(c.product_partitions_seen) == [0, 1]
        assert c.customer_partitions_seen[0] == (c.arrival_round - 1) % 3   # starts at its arrival round
        assert c.product_partitions_seen[0] == (c.arrival_round - 1) % 2
        assert c.released_round == c.arrival_round + max(3, 2) - 1
    assert [c.chunk_no for c in chunks] == sorted(c.chunk_no for c in chunks)
    assert [c.released_round for c in chunks] == sorted(c.released_round for c in chunks)  # FIFO


def test_chunk_not_released_until_both_passes_finish_and_h_cleanup():
    # 2 customer partitions, 3 product partitions: here the PRODUCT pass is the longer one
    buf, cs, ps, join = make_join(["C1", "C2", "C3"], ["P1", "P2", "P3", "P4", "P5"], cust_page=2, prod_page=2)
    assert (join.pc, join.pp) == (2, 3)
    r = rec("C1", "P5")
    feed(buf, [r])
    join.step()
    join.step()
    chunk = join.queue[0]
    assert chunk.customer_pass_done and not chunk.product_pass_done
    assert len(join.h_customer) == 0 and len(join.h_product) == 1   # left H.customer only
    assert r.customer_matches == 1 and r.product_matches == 0
    join.step()
    assert not join.queue and len(join.h_product) == 0
    assert join.take_completed() == [r] and r.product_matches == 1


def test_queue_never_longer_than_max_partitions():
    buf, cs, ps, join = make_join([f"C{i}" for i in range(9)], [f"P{i}" for i in range(4)],
                                  cust_page=3, prod_page=2, chunk=1)
    for i in range(20):
        feed(buf, [rec(f"C{i % 9}", f"P{i % 4}")])
        join.step()
        assert len(join.queue) <= max(join.pc, join.pp)


# ------------------------------------------------------------------ multi-map behaviour
def test_many_records_share_keys_within_and_across_chunks():
    buf, cs, ps, join = make_join(["C1", "C2", "C3", "C4"], ["P1", "P2", "P3"], cust_page=2, prod_page=2, chunk=3)
    records = [rec("C3", "P2") for _ in range(7)] + [rec("C3", "P3"), rec("C1", "P2")]
    feed(buf, records)
    counts = join.drain()
    out = join.take_completed()
    assert len(out) == 9 and counts["balanced"]
    assert all(r.customer_matches == 1 and r.product_matches == 1 for r in out)
    assert all(r.customer["marital_status"] == f"status-{r.customer_id}" for r in out)
    assert all(r.product["product_name"] == f"NAME-{r.product_id}" for r in out)


def test_identical_line_items_both_kept():
    buf, cs, ps, join = make_join(["C1"], ["P1"])
    x = rec("C1", "P1", sid=10, qty=6)
    y = rec("C1", "P1", sid=11, qty=6)               # same content, different source row
    feed(buf, [x, y])
    join.drain()
    assert {r.source_record_id for r in join.take_completed()} == {"ON-10", "ON-11"}


def test_product_ids_are_case_sensitive():
    buf, cs, ps, join = make_join(["C1"], ["85123A", "85123a", "22728"], prod_page=2)
    upper, lower = rec("C1", "85123A"), rec("C1", "85123a")
    feed(buf, [upper, lower])
    join.drain()
    assert upper.product["product_name"] == "NAME-85123A"
    assert lower.product["product_name"] == "NAME-85123a"
    assert upper.product_id == "85123A" and lower.product_id == "85123a"


def test_original_fields_unchanged():
    buf, cs, ps, join = make_join(["17850"], ["85123A"])
    r = mj.SalesRecord("PE-7", "536365", "17850", "85123A", 6, Decimal("2.550"),
                       datetime(2010, 12, 1, 8, 26), cfg.PERIODIC, cfg.PROCESSING_PERIODIC)
    before = (r.source_record_id, r.transaction_id, r.customer_id, r.product_id, r.quantity,
              r.unit_price, r.event_time, r.sales_mode, r.processing_mode)
    buf.put(r, PERIODIC_LANE)
    join.drain()
    assert (r.source_record_id, r.transaction_id, r.customer_id, r.product_id, r.quantity,
            r.unit_price, r.event_time, r.sales_mode, r.processing_mode) == before
    assert r.product == {"product_name": "NAME-85123A", "product_category": "Toys",
                         "supplier_id": "SUP01", "supplier_name": "Northwind Supplies"}
    assert set(r.customer) == set(cfg.CUSTOMER_MD_COLUMNS[1:])


# ------------------------------------------------------------------ page boundaries
def test_keys_at_page_edges_and_short_last_page():
    cust = ["C1", "C2", "C3", "C4", "C5"]              # page 2 -> [C1,C2] [C3,C4] [C5]
    prod = ["P1", "P2", "P3", "P4", "P5", "P6", "P7"]  # page 3 -> [P1,P2,P3] [P4,P5,P6] [P7]
    buf, cs, ps, join = make_join(cust, prod, cust_page=2, prod_page=3, chunk=4)
    records = [rec(c, p) for c in cust for p in ("P1", "P3", "P4", "P6", "P7")]
    feed(buf, records)
    join.drain()
    out = join.take_completed()
    assert len(out) == len(records) == 25
    assert all(r.fully_enriched for r in out)
    assert (join.pc, join.pp) == (3, 3)
    assert len(cs.read_partition(2)) == 1 and len(ps.read_partition(2)) == 1   # short last pages


def test_disk_buffer_holds_one_partition_per_table():
    buf, cs, ps, join = make_join([f"C{i}" for i in range(5)], [f"P{i}" for i in range(5)],
                                  cust_page=2, prod_page=3)
    feed(buf, [rec("C0", "P0")])
    while join.step() is not None:
        assert len(join.disk_customer) <= 2 and len(join.disk_product) <= 3
    assert len(cs.reads) == len(ps.reads) == join.round_no   # one read per table per iteration


# ------------------------------------------------------------------ no loss, no duplicates
def test_no_record_lost_or_duplicated_with_staggered_arrivals():
    cust = [f"C{i:03d}" for i in range(11)]
    prod = [f"P{i:03d}" for i in range(8)]
    buf, cs, ps, join = make_join(cust, prod, cust_page=3, prod_page=3, chunk=4, capacity=10)
    sent = []
    for i in range(60):
        r = rec(cust[(i * 7) % 11], prod[(i * 5) % 8], mode=cfg.ONLINE if i % 3 else cfg.PERIODIC)
        while not buf.put(r, lane_for(r)):          # buffer full -> let MESHJOIN run
            join.step()
        sent.append(r.source_record_id)
        if i % 4 == 0:
            join.step()
        assert join.counts()["balanced"]
        assert len(buf) <= 10
    final = join.drain()
    out = [r.source_record_id for r in join.take_completed()]
    assert final["balanced"] and final["buffer_received"] == 60 and final["entered_h"] == 60
    assert final["records_in_h"] == 0 and final["stream_buffer"] == 0
    assert Counter(out) == Counter(sent)            # every record exactly once
    assert len(join.h_customer) == 0 and len(join.h_product) == 0


# ------------------------------------------------------------------ unmatched records
def test_unmatched_records_are_kept_and_counted():
    buf, cs, ps, join = make_join(["C1", "C2"], ["P1", "P2"])
    good = rec("C1", "P1")
    no_cust = rec("C9", "P1")
    no_prod = rec("C2", "P9")
    neither = rec("C9", "P9")
    feed(buf, [good, no_cust, no_prod, neither])
    counts = join.drain()
    assert join.take_completed() == [good]
    assert list(join.unmatched) == [no_cust, no_prod, neither]
    assert counts["unmatched"] == 3 and counts["completed"] == 1 and counts["balanced"]
    assert "customer_id 'C9'" in no_cust.unmatched_reason and "product" not in no_cust.unmatched_reason
    assert "product_id 'P9'" in no_prod.unmatched_reason
    assert "customer_id" in neither.unmatched_reason and "product_id" in neither.unmatched_reason
    assert no_cust.product_matches == 1             # the pass that could match still did


# ------------------------------------------------------------------ empty rounds, idle, drain
def test_idle_when_buffer_and_queue_empty_reads_nothing():
    buf, cs, ps, join = make_join(["C1"], ["P1"])
    assert join.step() is None
    assert cs.reads == [] and ps.reads == [] and join.round_no == 0


def test_round_without_new_records_keeps_old_chunks_moving():
    buf, cs, ps, join = make_join(["C1", "C2", "C3"], ["P1"], cust_page=1, prod_page=1)
    feed(buf, [rec("C3", "P1")])
    first = join.step()
    second = join.step()
    third = join.step()
    assert first["new_records"] == 1 and second["new_records"] == 0 and third["new_records"] == 0
    assert third["released_chunks"] == 1 and len(join.take_completed()) == 1


def test_drain_processes_only_what_was_accepted():
    buf, cs, ps, join = make_join(["C1", "C2", "C3"], ["P1", "P2"], cust_page=1, prod_page=1, chunk=2)
    feed(buf, [rec("C1", "P1"), rec("C2", "P2"), rec("C3", "P1")])
    join.step()                                      # 2 in H, 1 still in the buffer
    not_yet_released = rec("C1", "P2", mode=cfg.PERIODIC)   # e.g. a later periodic group: never put in buffer
    counts = join.drain()
    assert counts["stream_buffer"] == 0 and counts["queue_chunks"] == 0 and counts["records_in_h"] == 0
    assert counts["entered_h"] == 3 and counts["completed"] == 3 and counts["balanced"]
    assert not_yet_released.customer_matches == 0   # drain did not fetch anything new
    assert join.step() is None


def test_more_than_one_match_is_reported_as_error():
    buf, cs, ps, join = make_join(["C1"], ["P1"])
    r = rec("C1", "P1")
    r.customer_matches = 1                          # simulate a bug: already matched once
    feed(buf, [r])
    with pytest.raises(RuntimeError):
        join.drain()


# ------------------------------------------------------------------ stream buffer
def test_buffer_capacity_and_priority():
    buf = StreamBuffer(5)
    p = [rec("C1", "P1", mode=cfg.PERIODIC) for _ in range(2)]
    o = [rec("C1", "P1") for _ in range(2)]
    rcv = rec("C1", "P1", mode=cfg.PERIODIC)
    assert buf.put(p[0], PERIODIC_LANE) and buf.put(rcv, RECOVERED_LANE) and buf.put(p[1], PERIODIC_LANE)
    assert buf.put(o[0], ONLINE_LANE) and buf.put(o[1], ONLINE_LANE)
    assert not buf.put(rec("C1", "P1"), ONLINE_LANE)          # full: refused, caller keeps the record
    assert buf.counts() == {"online": 2, "periodic": 2, "recovered": 1, "total": 5, "capacity": 5,
                            "received_total": 5, "taken_total": 0}
    assert buf.take(3) == [o[0], o[1], p[0]]                  # online first, then periodic (FIFO)
    assert buf.take(10) == [p[1], rcv]                        # recovered last
    assert len(buf) == 0 and buf.free_space() == 5
    assert (buf.received_total, buf.taken_total) == (5, 5)         # refused put is not counted


def test_buffer_rejects_wrong_lane():
    buf = StreamBuffer(3)
    with pytest.raises(ValueError):
        buf.put(rec("C1", "P1", mode=cfg.PERIODIC), ONLINE_LANE)
    with pytest.raises(ValueError):
        buf.put(rec("C1", "P1"), PERIODIC_LANE)
    with pytest.raises(ValueError):
        buf.put(rec("C1", "P1"), "shed")


def test_put_wait_blocks_until_space():
    buf = StreamBuffer(1)
    buf.put(rec("C1", "P1"), ONLINE_LANE)
    assert buf.put_wait(rec("C1", "P1"), ONLINE_LANE, timeout=0.05) is False
    done = []
    t = threading.Thread(target=lambda: done.append(buf.put_wait(rec("C1", "P1"), ONLINE_LANE, timeout=5)))
    t.start()
    buf.take(1)
    t.join(5)
    assert done == [True] and len(buf) == 1


def test_real_settings():
    assert cfg.STREAM_BUFFER_LIMIT == 1000 and cfg.CHUNK_SIZE == 500 and cfg.PARTITION_SIZE == 500
    assert StreamBuffer().capacity == 1000
    buf, cs, ps, join = make_join(["C1"], ["P1"])
    assert mj.MeshJoin(buf, cs, ps).chunk_size == 500


# ------------------------------------------------------------------ record builders and MySQL reader
def test_record_builders():
    on = mj.online_record(1, {"transaction_id": "536365", "customer_id": "17850", "product_id": "85123A",
                              "quantity": "6", "unit_price": "2.55", "event_time": "2010-12-01 08:26:00"})
    assert (on.source_record_id, on.sales_mode, on.processing_mode) == ("ON-1", "Online", "NEAR_REAL_TIME")
    assert on.unit_price == Decimal("2.55") and on.event_time == datetime(2010, 12, 1, 8, 26)
    pe = mj.periodic_record({"staging_id": 42, "transaction_id": "536370", "customer_id": "12583",
                             "product_id": "22728", "quantity": 24, "unit_price": Decimal("3.750"),
                             "event_time": datetime(2010, 12, 1, 8, 45)})
    assert (pe.source_record_id, pe.sales_mode, pe.processing_mode) == ("PE-42", "Periodic", "PERIODIC")


class FakeCursor:
    def __init__(self, log, rows):
        self.log, self.rows, self._result = log, rows, None

    def execute(self, sql, params=()):
        self.log.append((sql, params))
        if sql.startswith("SELECT COUNT(*)"):
            self._result = [(len(self.rows),)]
        else:
            limit, offset = params
            self._result = self.rows[offset:offset + limit]

    def fetchone(self):
        return self._result[0]

    def fetchall(self):
        return self._result

    def close(self):
        pass


class FakeConn:
    def __init__(self, rows):
        self.log, self.rows = [], rows

    def cursor(self):
        return FakeCursor(self.log, self.rows)

    def commit(self):
        pass


def test_mysql_reader_reads_one_page_per_call():
    rows = [(bytearray(f"{i:05d}".encode()), "x") for i in range(1203)]
    conn = FakeConn(rows)
    reader = mj.MySQLPartitionReader(conn, "product_master_data", ["product_id", "product_name"])
    assert reader.page_size == 500 and reader.partition_count == 3
    page = reader.read_partition(2)
    assert len(page) == 203 and page[0] == ("01000", "x")                 # bytes decoded to text
    sql, params = conn.log[-1]
    assert "ORDER BY `product_id` LIMIT %s OFFSET %s" in sql and params == (500, 1000)


def test_balance_counts_records_waiting_in_the_buffer():
    buf, cs, ps, join = make_join(["C1", "C2", "C3"], ["P1"], cust_page=1, prod_page=1, chunk=2)
    feed(buf, [rec("C1", "P1") for _ in range(5)])
    c = join.counts()                                # nothing taken yet: all 5 are only in the buffer
    assert (c["buffer_received"], c["stream_buffer"], c["entered_h"], c["records_in_h"]) == (5, 5, 0, 0)
    assert c["balanced"]
    join.step()                                      # 2 move into H, 3 still wait
    c = join.counts()
    assert (c["buffer_received"], c["stream_buffer"], c["entered_h"], c["records_in_h"]) == (5, 3, 2, 2)
    assert c["balanced"]
    while join.step() is not None:
        c = join.counts()
        assert c["buffer_received"] == c["stream_buffer"] + c["records_in_h"] + c["completed"] + c["unmatched"]
    assert join.counts()["completed"] == 5
