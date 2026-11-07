"""
Real-data integration test for MESHJOIN (read-only).

Runs the real MeshJoin + StreamBuffer + MySQLPartitionReader (page size 500) against the loaded
customer_master_data / product_master_data tables in MySQL, using a sample of real online sales
records from Data/online_sales_stream.csv.

Read-only: the session is set to READ ONLY (MySQL refuses any write), and the row counts of all
10 project tables are compared before and after.

This file is NOT collected by pytest (its name does not start with test_), because it needs the
MySQL password typed at run time. Run it from the project folder:

    py tests/integration_meshjoin_real.py              (sample = first 5,000 online records)
    py tests/integration_meshjoin_real.py 20000        (bigger sample, minimum 1,000)
"""

import os
import sys
import time
from collections import Counter, deque
from decimal import Decimal

import pandas as pd

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT, "Mesh-Join"))
import config as cfg  # noqa: E402
import database as db  # noqa: E402
import meshjoin as mj  # noqa: E402
from stream_buffer import ONLINE_LANE, StreamBuffer  # noqa: E402

DATA = os.path.join(PROJECT, "Data")
ALL_TABLES = ["Dim_Customer", "Dim_Product", "Dim_Supplier", "Dim_Store", "Dim_Time", "Fact_Sales",
              "customer_master_data", "product_master_data", "periodic_sales_data", "shed_table"]
EXPECTED_PARTITIONS = {"customer": 9, "product": 8}
CONTROL_ID = "CTRL-CASE"   # one extra, clearly labelled control record (not part of the real sample)


class Result:
    def __init__(self):
        self.failed = []

    def check(self, ok, message):
        print(f"  {'PASS' if ok else 'FAIL'}  {message}")
        if not ok:
            self.failed.append(message)


def table_counts(conn):
    return {t: db.fetch_one(conn, f"SELECT COUNT(*) FROM `{t}`")[0] for t in ALL_TABLES}


def read_whole_table_by_pages(reader):
    """Every partition once, to check the paging itself (keys unique, ordered, <= 500 per page)."""
    rows, sizes = [], []
    for k in range(reader.partition_count):
        page = reader.read_partition(k)
        sizes.append(len(page))
        rows.extend(page)
    return rows, sizes


def run_integration(conn, sample_size, online_csv=os.path.join(DATA, "online_sales_stream.csv")):
    r = Result()
    started = time.perf_counter()

    print("0. Read-only session")
    cur = conn.cursor()
    cur.execute("SET SESSION TRANSACTION READ ONLY")
    cur.close()
    read_only = db.fetch_one(conn, "SELECT @@session.transaction_read_only")[0]
    r.check(int(read_only) == 1, f"session transaction_read_only = {read_only}")
    conn.rollback()                      # fresh snapshot (REPEATABLE READ)
    before = table_counts(conn)

    print("1. Master Data partitions (MySQLPartitionReader, page size 500)")
    customers = mj.MySQLPartitionReader(conn, "customer_master_data", cfg.CUSTOMER_MD_COLUMNS)
    products = mj.MySQLPartitionReader(conn, "product_master_data", cfg.PRODUCT_MD_COLUMNS)
    r.check(customers.page_size == 500 and products.page_size == 500, "page size 500 for both tables")
    r.check(customers.partition_count == EXPECTED_PARTITIONS["customer"],
            f"customer partitions: {customers.partition_count} ({customers.row_count:,} tuples)")
    r.check(products.partition_count == EXPECTED_PARTITIONS["product"],
            f"product partitions: {products.partition_count} ({products.row_count:,} tuples)")
    for name, reader in (("customer", customers), ("product", products)):
        rows, sizes = read_whole_table_by_pages(reader)
        keys = [row[0] for row in rows]
        r.check(len(keys) == reader.row_count and len(set(keys)) == len(keys) and keys == sorted(keys)
                and max(sizes) <= 500 and all(s == 500 for s in sizes[:-1]),
                f"{name} pages {sizes}: every tuple exactly once, in key order")

    # independent reference copies of the Master Data, from the CSV files (test only)
    cust_csv = pd.read_csv(os.path.join(DATA, "customer_master_data.csv"), dtype=str, keep_default_na=False)
    prod_csv = pd.read_csv(os.path.join(DATA, "product_master_data.csv"), dtype=str, keep_default_na=False)
    cust_ref = {row[0]: dict(zip(mj.CUSTOMER_ATTRIBUTES, row[1:])) for row in cust_csv.itertuples(index=False)}
    prod_ref = {row[0]: dict(zip(mj.PRODUCT_ATTRIBUTES, row[1:])) for row in prod_csv.itertuples(index=False)}

    print(f"2. Sample: first {sample_size:,} records of online_sales_stream.csv (time order)")
    online = pd.read_csv(online_csv, dtype=str, keep_default_na=False, nrows=sample_size)
    records = [mj.online_record(i, row) for i, row in enumerate(online.to_dict("records"), start=1)]
    source = {rec.source_record_id: row for rec, row in zip(records, online.to_dict("records"))}
    line_items = Counter(tuple(row.values()) for row in source.values())
    sample_dups = sum(n - 1 for n in line_items.values() if n > 1)
    print(f"  records {len(records):,} | customers {online.customer_id.nunique():,} | "
          f"products {online.product_id.nunique():,} | duplicate line items {sample_dups:,} | "
          f"product ids containing letters {int(online.product_id.str.contains('[A-Za-z]').sum()):,}")
    missing_ref = [x for x in records if x.customer_id not in cust_ref or x.product_id not in prod_ref]
    r.check(not missing_ref, f"every sample customer/product id exists in the Master Data CSVs ({len(missing_ref)} missing)")
    control = mj.SalesRecord(CONTROL_ID, "CONTROL", records[0].customer_id, "85123a", 1,
                             records[0].unit_price, records[0].event_time, cfg.ONLINE,
                             cfg.PROCESSING_NEAR_REAL_TIME)   # lowercase id: must NOT match 85123A
    all_input = records + [control]

    print("3. MESHJOIN run (stream buffer 1,000, chunk 500)")
    buf = StreamBuffer()
    join = mj.MeshJoin(buf, customers, products)
    r.check((buf.capacity, join.chunk_size, join.pc, join.pp) == (1000, 500, 9, 8),
            f"settings: buffer {buf.capacity}, chunk {join.chunk_size}, Pc {join.pc}, Pp {join.pp}")
    balance_failures, early_releases, released_chunks = 0, 0, 0
    pending = deque(all_input)
    while pending or join.queue or len(buf):
        while pending and buf.put(pending[0], ONLINE_LANE):        # fill the buffer as far as it allows
            pending.popleft()
        queued_before = list(join.queue)
        if join.step() is None:
            break
        for chunk in queued_before:
            if chunk not in join.queue:                            # this chunk was released in this round
                released_chunks += 1
                if sorted(chunk.customer_partitions_seen) != list(range(join.pc)) or \
                        sorted(chunk.product_partitions_seen) != list(range(join.pp)):
                    early_releases += 1
        for chunk in join.queue:                                   # still queued: must not be finished
            if chunk.customer_pass_done and chunk.product_pass_done:
                early_releases += 1
        c = join.counts()
        if not (c["balanced"] and c["entered_h"] == c["records_in_h"] + c["completed"] + c["unmatched"]
                and c["buffer_received"] == c["stream_buffer"] + c["records_in_h"] + c["completed"] + c["unmatched"]):
            balance_failures += 1
        if len(buf) > 1000:
            balance_failures += 1
    final = join.counts()
    completed = join.take_completed()
    unmatched = list(join.unmatched)
    r.check(balance_failures == 0, f"both balance equations held after every one of {final['round']} rounds")
    r.check(early_releases == 0, f"no chunk released before both passes ({released_chunks} chunks released, "
                                 f"each met 9 customer + 8 product partitions)")
    r.check(final["records_in_h"] == 0 and final["stream_buffer"] == 0 and not pending, "nothing left in buffer or H")
    r.check(join.partition_reads == {"customer": final["round"], "product": final["round"]},
            f"one partition per table per round: {join.partition_reads}")

    print("4. Results against the source and the Master Data")
    out_ids = Counter(x.source_record_id for x in completed) + Counter(x.source_record_id for x in unmatched)
    r.check(out_ids == Counter(x.source_record_id for x in all_input), "every input record came out exactly once")
    real_unmatched = [x for x in unmatched if x.source_record_id != CONTROL_ID]
    r.check(len(completed) == len(records) and not real_unmatched,
            f"completed {len(completed):,} = sample {len(records):,}; real records unmatched: {len(real_unmatched)}")
    r.check([x.source_record_id for x in unmatched] == [CONTROL_ID]
            and control.product_matches == 0 and "85123a" in (control.unmatched_reason or ""),
            f"control record with product '85123a' is unmatched (reason: {control.unmatched_reason})")
    r.check(all(x.customer_matches == 1 and x.product_matches == 1 for x in completed),
            "every completed record matched exactly once per pass")
    bad_cust = [x for x in completed if x.customer != cust_ref[x.customer_id]]
    bad_prod = [x for x in completed if x.product != prod_ref[x.product_id]]
    r.check(not bad_cust, f"customer attributes equal Master Data (mismatches {len(bad_cust)})")
    r.check(not bad_prod, f"product name, category, supplier id and name equal Master Data (mismatches {len(bad_prod)})")
    changed = [x for x in completed if (x.transaction_id, x.customer_id, x.product_id, str(x.quantity),
                                        x.event_time.strftime(cfg.EVENT_TIME_FORMAT), x.sales_mode) !=
               tuple(source[x.source_record_id][k] for k in ("transaction_id", "customer_id", "product_id",
                                                              "quantity", "event_time", "sales_mode"))
               or x.unit_price != Decimal(source[x.source_record_id]["unit_price"])]
    r.check(not changed, f"original fields unchanged, product id case preserved (changed {len(changed)})")
    out_items = Counter((x.transaction_id, x.customer_id, x.product_id, str(x.quantity), str(x.unit_price),
                         x.event_time.strftime(cfg.EVENT_TIME_FORMAT), x.sales_mode) for x in completed)
    out_dups = sum(n - 1 for n in out_items.values() if n > 1)
    r.check(out_dups == sample_dups, f"duplicate line items preserved: output {out_dups:,} = sample {sample_dups:,}")
    lettered = [x for x in completed if any(ch.isalpha() for ch in x.product_id)]
    r.check(all(x.product["product_name"] == prod_ref[x.product_id]["product_name"] for x in lettered),
            f"{len(lettered):,} records with letters in product_id matched their exact-case product")
    used_cp = {k for k in range(join.pc) if any(cid in {row[0] for row in customers.read_partition(k)}
                                                  for cid in set(online.customer_id))}
    print(f"  sample customers are spread over customer partitions {sorted(used_cp)}")

    print("5. Database unchanged")
    conn.rollback()                      # fresh snapshot, not the one from the start
    after = table_counts(conn)
    r.check(after == before, f"row counts of all 10 tables unchanged: {after}")

    duration = time.perf_counter() - started
    print("-" * 70)
    print(f"Sample {len(records):,} real records (+1 control) | rounds {final['round']} | "
          f"completed {len(completed):,} | unmatched real {len(real_unmatched)} | "
          f"duplicates preserved {out_dups:,} | duration {duration:.1f} s")
    print("MESHJOIN REAL-DATA INTEGRATION TEST:", "FAILED" if r.failed else "PASSED")
    return not r.failed


if __name__ == "__main__":
    size = int(sys.argv[1]) if len(sys.argv) > 1 else 5000
    if size < 1000:
        print("Use a sample of at least 1,000 records.")
        sys.exit(1)
    try:
        conn = db.connect(db.prompt_connection_settings(ask_database=True))
    except (db.MySQLError, RuntimeError) as e:
        print(f"ERROR: {e}")
        sys.exit(1)
    try:
        ok = run_integration(conn, size)
    finally:
        conn.rollback()
        conn.close()
    sys.exit(0 if ok else 1)
