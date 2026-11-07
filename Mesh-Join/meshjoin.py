"""
meshjoin.py
MESHJOIN (Polyzotis 2008) as described in the assignment, Sections 4.1, 4.2 and 12.

Components (names as in the PDF):
  * Stream buffer   - stream_buffer.StreamBuffer (1,000 transactions)
  * Hash table H    - a multi-map. Two indexes over the SAME record objects (no copies):
                      H.customer  customer_id -> [records]   (records still in their customer pass)
                      H.product   product_id  -> [records]   (records still in their product pass)
  * Queue           - Chunk nodes in arrival order; a node points to its records (w <= 500)
  * Disk buffer     - one customer partition and one product partition (500 tuples each)
  * Master Data R   - the MySQL tables customer_master_data / product_master_data, read one
                      partition per iteration (never loaded whole into Python)

One iteration (step):
  1. Read the next customer partition and the next product partition into the disk buffer.
     Two independent cyclic cursors: customer 0..Pc-1, product 0..Pp-1 (decision A-02).
  2. Take up to w transactions from the stream buffer (online first) as one new chunk; add them to
     H.customer and H.product and put the chunk at the end of the queue.
  3. Probe: each customer tuple in the disk buffer is looked up in H.customer; every match gets the
     customer attributes. Each product tuple is looked up in H.product; every match gets the product
     name, category and supplier. (The store is added outside MESHJOIN, decision A-03.)
  4. Credit this iteration's partitions to every chunk still in that pass. A chunk that has met all
     Pp product partitions leaves H.product; one that has met all Pc customer partitions leaves
     H.customer. A chunk leaves the queue only when BOTH passes are complete. Its records then go to
     `completed` (fully enriched) or `unmatched` (a master-data tuple was never found).

Why exactly once: a chunk is in H.customer for exactly Pc consecutive iterations, and the customer
cursor visits Pc consecutive (cyclic) partitions in those iterations - each partition once. A
chunk is credited only in iterations in which it was already in H when the probe ran, so it is
never credited for a scan that happened before it arrived. The same holds for products with Pp.

No threads, load shedding or DW loading here (Phases 6-8).
"""

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal

import config as cfg

CUSTOMER_ATTRIBUTES = cfg.CUSTOMER_MD_COLUMNS[1:]   # gender ... marital_status
PRODUCT_ATTRIBUTES = cfg.PRODUCT_MD_COLUMNS[1:]     # product_name, product_category, supplier_id, supplier_name


# ------------------------------------------------------------------ the transaction
@dataclass(eq=False)
class SalesRecord:
    """One transaction (one product in one cart). Original fields are never changed by MESHJOIN."""
    source_record_id: str          # 'ON-<line>' or 'PE-<staging_id>': unique per source row
    transaction_id: str
    customer_id: str               # business key used for matching (NOT the fact's foreign key)
    product_id: str                # business key used for matching, case-sensitive
    quantity: int
    unit_price: Decimal
    event_time: datetime
    sales_mode: str                # Online / Periodic
    processing_mode: str           # NEAR_REAL_TIME / PERIODIC
    customer: dict = None          # filled by the customer pass
    product: dict = None           # filled by the product pass
    customer_matches: int = 0      # must end as exactly 1
    product_matches: int = 0       # must end as exactly 1
    unmatched_reason: str = None   # set only if a pass found no master-data tuple

    @property
    def fully_enriched(self):
        return self.customer_matches == 1 and self.product_matches == 1


def online_record(line_no, row):
    """Record from one data line of online_sales_stream.csv (line_no 1 = first data line)."""
    return SalesRecord(f"ON-{line_no}", str(row["transaction_id"]), str(row["customer_id"]),
                       str(row["product_id"]), int(row["quantity"]), Decimal(str(row["unit_price"])),
                       _as_datetime(row["event_time"]), cfg.ONLINE, cfg.PROCESSING_NEAR_REAL_TIME)


def periodic_record(row):
    """Record from one periodic_sales_data row (dict with staging_id and the sales columns)."""
    return SalesRecord(f"PE-{row['staging_id']}", str(row["transaction_id"]), str(row["customer_id"]),
                       str(row["product_id"]), int(row["quantity"]), Decimal(str(row["unit_price"])),
                       _as_datetime(row["event_time"]), cfg.PERIODIC, cfg.PROCESSING_PERIODIC)


def _as_datetime(value):
    return value if isinstance(value, datetime) else datetime.strptime(str(value), cfg.EVENT_TIME_FORMAT)


# ------------------------------------------------------------------ hash table H (multi-map)
class MultiMap:
    """key -> list of records. Many records may share one key. Removal is by object identity."""

    def __init__(self):
        self._map = {}
        self._size = 0

    def add(self, key, record):
        self._map.setdefault(key, []).append(record)
        self._size += 1

    def get(self, key):
        return self._map.get(key, ())

    def remove(self, key, record):
        bucket = self._map[key]
        for i, r in enumerate(bucket):
            if r is record:
                del bucket[i]
                break
        else:
            raise KeyError(f"{record.source_record_id} not in H under {key!r}")
        if not bucket:
            del self._map[key]
        self._size -= 1

    def __len__(self):
        return self._size

    def keys(self):
        return self._map.keys()


# ------------------------------------------------------------------ queue node
@dataclass(eq=False)
class Chunk:
    chunk_no: int
    arrival_round: int
    records: list                                         # pointers to the records in H
    customer_partitions_seen: list = field(default_factory=list)
    product_partitions_seen: list = field(default_factory=list)
    customer_pass_done: bool = False
    product_pass_done: bool = False
    released_round: int = None


# ------------------------------------------------------------------ Master Data R on disk
class MySQLPartitionReader:
    """
    Reads ONE partition of a master-data table per call:
        SELECT <columns> FROM <table> ORDER BY <key> LIMIT 500 OFFSET k*500
    The table is never loaded whole. The partition count is taken from the loaded table.
    """

    def __init__(self, conn, table, columns, page_size=cfg.PARTITION_SIZE):
        self.conn, self.table, self.columns, self.page_size = conn, table, list(columns), page_size
        cur = conn.cursor()
        try:
            cur.execute(f"SELECT COUNT(*) FROM `{table}`")
            self.row_count = cur.fetchone()[0]
        finally:
            cur.close()
        self.partition_count = -(-self.row_count // page_size)
        if self.partition_count == 0:
            raise RuntimeError(f"{table} is empty - load the Master Data first")
        cols = ", ".join(f"`{c}`" for c in self.columns)
        self._sql = f"SELECT {cols} FROM `{table}` ORDER BY `{self.columns[0]}` LIMIT %s OFFSET %s"

    def read_partition(self, k):
        cur = self.conn.cursor()
        try:
            cur.execute(self._sql, (self.page_size, k * self.page_size))
            rows = cur.fetchall()
        finally:
            cur.close()
        self.conn.commit()  # end the read snapshot so the next read is fresh
        return [tuple(v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v for v in r) for r in rows]


# ------------------------------------------------------------------ MESHJOIN
class MeshJoin:
    def __init__(self, stream_buffer, customer_source, product_source, chunk_size=cfg.CHUNK_SIZE):
        self.buffer = stream_buffer
        self.customer_source, self.product_source = customer_source, product_source
        self.chunk_size = chunk_size
        self.pc = customer_source.partition_count
        self.pp = product_source.partition_count
        if self.pc < 1 or self.pp < 1:
            raise ValueError("both master-data tables need at least one partition")
        self.customer_cursor = 0          # next customer partition to read
        self.product_cursor = 0           # next product partition to read
        self.h_customer = MultiMap()      # H, customer index
        self.h_product = MultiMap()       # H, product index
        self.queue = deque()              # oldest chunk at the left
        self.disk_customer = []           # disk buffer: current customer partition
        self.disk_product = []            # disk buffer: current product partition
        self.disk_customer_no = None
        self.disk_product_no = None
        self.completed = deque()          # fully enriched records, for the DW loader (Phase 6)
        self.unmatched = deque()          # records that could not be enriched - kept, never dropped
        self.round_no = 0
        self.chunks_created = 0
        self.entered_h_total = 0          # records moved from the stream buffer into H (step 2)
        self.completed_total = 0
        self.unmatched_total = 0
        self.partition_reads = {"customer": 0, "product": 0}

    # ------------------------------------------------------------ one iteration
    def step(self):
        """
        Run one MESHJOIN iteration. Returns None (and reads nothing) when there is no work at all:
        the stream buffer is empty AND no chunk is in the queue. Otherwise returns a small report.
        """
        if not self.queue and len(self.buffer) == 0:
            return None
        self.round_no += 1

        # 1. disk buffer <- next partition of each master-data table (independent cyclic cursors)
        cp, pp = self.customer_cursor, self.product_cursor
        self.disk_customer = self.customer_source.read_partition(cp)
        self.disk_product = self.product_source.read_partition(pp)
        self.disk_customer_no, self.disk_product_no = cp, pp
        self.partition_reads["customer"] += 1
        self.partition_reads["product"] += 1
        self.customer_cursor = (cp + 1) % self.pc
        self.product_cursor = (pp + 1) % self.pp

        # 2. new chunk from the stream buffer (online first) -> H and queue
        new = self.buffer.take(self.chunk_size)
        if new:
            self.chunks_created += 1
            chunk = Chunk(self.chunks_created, self.round_no, new)
            for r in new:
                self.h_customer.add(r.customer_id, r)
                self.h_product.add(r.product_id, r)
            self.queue.append(chunk)
            self.entered_h_total += len(new)

        # 3. probe H with every tuple in the disk buffer
        for tup in self.disk_customer:
            for r in self.h_customer.get(tup[0]):
                r.customer = dict(zip(CUSTOMER_ATTRIBUTES, tup[1:]))
                r.customer_matches += 1
        for tup in self.disk_product:
            for r in self.h_product.get(tup[0]):
                r.product = dict(zip(PRODUCT_ATTRIBUTES, tup[1:]))
                r.product_matches += 1

        # 4. credit this iteration's partitions; finished passes leave their index of H
        for chunk in self.queue:
            if not chunk.customer_pass_done:
                chunk.customer_partitions_seen.append(cp)
                if len(chunk.customer_partitions_seen) == self.pc:
                    chunk.customer_pass_done = True
                    for r in chunk.records:
                        self.h_customer.remove(r.customer_id, r)
            if not chunk.product_pass_done:
                chunk.product_partitions_seen.append(pp)
                if len(chunk.product_partitions_seen) == self.pp:
                    chunk.product_pass_done = True
                    for r in chunk.records:
                        self.h_product.remove(r.product_id, r)

        # 5. release the oldest chunks whose BOTH passes are complete
        released = 0
        while self.queue and self.queue[0].customer_pass_done and self.queue[0].product_pass_done:
            chunk = self.queue.popleft()
            chunk.released_round = self.round_no
            self._release(chunk)
            released += 1
        return {"round": self.round_no, "customer_partition": cp, "product_partition": pp,
                "new_records": len(new), "released_chunks": released, "queue_length": len(self.queue)}

    def _release(self, chunk):
        for r in chunk.records:
            if r.customer_matches > 1 or r.product_matches > 1:
                raise RuntimeError(f"{r.source_record_id} matched more than once - MESHJOIN error")
            if r.fully_enriched:
                self.completed.append(r)
                self.completed_total += 1
            else:
                missing = []
                if r.customer_matches == 0:
                    missing.append(f"customer_id {r.customer_id!r} not in customer master data")
                if r.product_matches == 0:
                    missing.append(f"product_id {r.product_id!r} not in product master data")
                r.unmatched_reason = "; ".join(missing)
                self.unmatched.append(r)
                self.unmatched_total += 1

    # ------------------------------------------------------------ draining and status
    def drain(self):
        """
        Process everything already received: the records in the stream buffer and the chunks in the
        queue. Runs iterations (with empty chunks when the buffer is empty) until both are empty.
        It never fetches anything new from the staging table or the online file - stopping those
        producers first is the job of the program's quit handling (Phase 8).
        """
        limit = self.round_no + (len(self.buffer) // self.chunk_size + 2) + max(self.pc, self.pp) + 1
        while self.step() is not None:
            if self.round_no > limit and len(self.buffer) == 0:
                raise RuntimeError("drain did not finish - MESHJOIN error")
        return self.counts()

    def take_completed(self):
        """Hand all fully enriched records to the DW loader (Phase 6)."""
        out = []
        while self.completed:
            out.append(self.completed.popleft())
        return out

    def records_in_h(self):
        return sum(len(c.records) for c in self.queue)

    def counts(self):
        """
        Two balances, both must always hold (no record lost or duplicated):
          entered_h       = records_in_h + completed + unmatched
              (a record counts as 'entered H' when step 2 moves it out of the stream buffer)
          buffer_received = stream_buffer + entered_h
              (a record counts as 'received' when a producer puts it into the stream buffer)
        so: buffer_received = stream_buffer + records_in_h + completed + unmatched.
        """
        in_h = self.records_in_h()
        in_buffer = len(self.buffer)
        received = self.buffer.received_total
        return {
            "round": self.round_no,
            "customer_partitions": self.pc,
            "product_partitions": self.pp,
            "buffer_received": received,
            "stream_buffer": in_buffer,
            "queue_chunks": len(self.queue),
            "records_in_h": in_h,
            "entered_h": self.entered_h_total,
            "completed": self.completed_total,
            "unmatched": self.unmatched_total,
            "balanced": (self.entered_h_total == in_h + self.completed_total + self.unmatched_total
                         and received == in_buffer + self.entered_h_total),
        }
