"""
dw_loader.py
Data consolidation (assignment Section 6.2) and loading into the star schema (Section 7).

Input: records that have finished BOTH MESHJOIN passes (MeshJoin.take_completed()), Online or
Periodic. Each record becomes exactly ONE Fact_Sales row (one product in one cart) - nothing is
aggregated by invoice, customer, product or time.

For every record:
  * store_id   = master_data.store_id_for(transaction_id, sales_mode)  (existing rule, outside
                 MESHJOIN, Section 5.4.2); store names from config.STORES
  * revenue    = quantity x unit_price, exact Decimal (Section 6.2 SALE), stored on the fact
  * time_key   = time_dimension.time_key(event_time) = YYYYMMDDHH (date AND hour, Section 8)
  * business keys -> surrogate keys (the fact never stores a business id as a foreign key):
        customer_id -> Dim_Customer.customer_key      product_id  -> Dim_Product.product_key
        supplier_id -> Dim_Supplier.supplier_key      store_id    -> Dim_Store.store_key
        date + hour -> Dim_Time.time_key
    A dimension value that is not yet in its table is inserted first (Section 7), using the
    attributes MESHJOIN added (customer / product / supplier) or config.STORES / time_parts.
  * sales_mode and processing_mode are copied unchanged (Section 6.2); invalid pairs are rejected,
    never corrected.

Transactions: one load(records) call = one database transaction (dimension rows + fact rows).
On any error everything is rolled back, keys learned in that transaction are discarded, and the
error is raised so the caller still holds the whole batch. Keys enter the cache only after COMMIT.

Duplicates: source_record_id ('ON-<data line of online_sales_stream.csv, 1 = first row after the
header>' or 'PE-<staging_id>', created in meshjoin.py) is UNIQUE on Fact_Sales. A record whose
source_record_id is already loaded is skipped and counted; identical-looking rows with different
source_record_ids are separate facts.

Periodic guard: a 'PE-' record is loaded only if its staging row is marked released = 1 (the hourly
release itself is done by PeriodicThread in Phase 7).

Unmatched records (no master-data tuple found) are never loaded; log_unmatched() appends them to
logs/unmatched_records.csv.

No threads, load shedding, recovery or commands here (Phase 7/8).

Section 16 bonus (only when the program runs with --live-cache): load(records, target="cache") writes
Live (online) results into Live_Cache instead of Fact_Sales - same checks, same dimension handling,
surrogate keys already resolved. flush_cache() later copies up to 500 cached rows into Fact_Sales and
deletes exactly those rows in ONE transaction. Without --live-cache nothing here changes: load(records)
inserts into Fact_Sales as before.
"""

import csv
import os
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

import config as cfg
from master_data import store_id_for
from meshjoin import CUSTOMER_ATTRIBUTES, PRODUCT_ATTRIBUTES, SalesRecord
from time_dimension import DIM_TIME_COLUMNS, time_key, time_parts

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_UNMATCHED_LOG = os.path.join(PROJECT_DIR, "logs", "unmatched_records.csv")
UNMATCHED_LOG_COLUMNS = ["source_record_id", "transaction_id", "customer_id", "product_id", "reason", "logged_at"]
REVENUE_STEP = Decimal("0.001")      # Fact_Sales.revenue is DECIMAL(14,3)
IN_LIST_SIZE = 1000                  # values per "WHERE x IN (...)" query

VALID_MODES = {
    (cfg.ONLINE, cfg.PROCESSING_NEAR_REAL_TIME): "ON-",
    (cfg.PERIODIC, cfg.PROCESSING_PERIODIC): "PE-",
}

# dimension -> (table, surrogate key, business key, attribute columns)
DIMENSIONS = {
    "customer": ("Dim_Customer", "customer_key", "customer_id", list(CUSTOMER_ATTRIBUTES)),
    "product": ("Dim_Product", "product_key", "product_id", ["product_name", "product_category"]),
    "supplier": ("Dim_Supplier", "supplier_key", "supplier_id", ["supplier_name"]),
    "store": ("Dim_Store", "store_key", "store_id", ["store_name", "city"]),
}
CACHE_TABLE = "Live_Cache"
FLUSH_BATCH = 500                    # cached rows copied per transaction (Section 16 bonus)
FACT_COLUMNS = ["source_record_id", "transaction_id", "customer_key", "product_key", "supplier_key",
                "store_key", "time_key", "quantity", "revenue", "sales_mode", "processing_mode"]


class LoadError(Exception):
    """A batch could not be loaded. Nothing from the batch was committed."""


# ------------------------------------------------------------------ consolidation (no database)
@dataclass(frozen=True)
class Consolidated:
    """One prepared DW tuple: business keys + attributes for the dimensions + the fact measures."""
    source_record_id: str
    transaction_id: str
    sales_mode: str
    processing_mode: str
    quantity: int
    revenue: Decimal
    time_key: int
    dims: dict          # dimension name -> (business key, attribute tuple)


def check_record(r):
    """Reject (never repair) anything that is not a complete, valid MESHJOIN result."""
    if not isinstance(r, SalesRecord):
        raise LoadError(f"not a SalesRecord: {r!r}")
    if not r.fully_enriched:
        raise LoadError(f"{r.source_record_id}: not fully enriched by both MESHJOIN passes "
                        f"(customer matches {r.customer_matches}, product matches {r.product_matches}); "
                        f"use log_unmatched() for it")
    prefix = VALID_MODES.get((r.sales_mode, r.processing_mode))
    if prefix is None:
        raise LoadError(f"{r.source_record_id}: invalid sales_mode/processing_mode pair "
                        f"{r.sales_mode!r}/{r.processing_mode!r}")
    if not r.source_record_id.startswith(prefix):
        raise LoadError(f"{r.source_record_id}: id prefix does not match sales_mode {r.sales_mode!r}")
    if not isinstance(r.unit_price, Decimal):
        raise LoadError(f"{r.source_record_id}: unit_price must be Decimal, got {type(r.unit_price).__name__}")
    if not isinstance(r.quantity, int) or r.quantity <= 0 or r.unit_price <= 0:
        raise LoadError(f"{r.source_record_id}: quantity and unit price must be positive")
    if not isinstance(r.event_time, datetime):
        raise LoadError(f"{r.source_record_id}: event_time must be a datetime")
    if set(r.customer or {}) != set(CUSTOMER_ATTRIBUTES) or set(r.product or {}) != set(PRODUCT_ATTRIBUTES):
        raise LoadError(f"{r.source_record_id}: enriched attributes incomplete")


def revenue_of(quantity, unit_price):
    """SALE = QUANTITY x PRICE (Section 6.2), exact Decimal arithmetic, no float."""
    value = Decimal(quantity) * unit_price
    if value.quantize(REVENUE_STEP) != value:
        raise LoadError(f"revenue {value} has more than 3 decimals")
    return value.quantize(REVENUE_STEP)


def consolidate(r):
    """Build the DW tuple for one record. The record itself is not modified."""
    check_record(r)
    store_id = store_id_for(r.transaction_id, r.sales_mode)
    if store_id not in cfg.STORES:
        raise LoadError(f"{r.source_record_id}: store {store_id} is not one of the five stores")
    store_name, city = cfg.STORES[store_id]
    return Consolidated(
        source_record_id=r.source_record_id,
        transaction_id=r.transaction_id,
        sales_mode=r.sales_mode,
        processing_mode=r.processing_mode,
        quantity=r.quantity,
        revenue=revenue_of(r.quantity, r.unit_price),
        time_key=time_key(r.event_time),
        dims={
            "customer": (r.customer_id, tuple(r.customer[a] for a in CUSTOMER_ATTRIBUTES)),
            "product": (r.product_id, (r.product["product_name"], r.product["product_category"])),
            "supplier": (r.product["supplier_id"], (r.product["supplier_name"],)),
            "store": (store_id, (store_name, city)),
        },
    )


# ------------------------------------------------------------------ MySQL access (parameterized)
def _text(v):
    return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v


def _chunks(values):
    values = list(values)
    for i in range(0, len(values), IN_LIST_SIZE):
        yield values[i:i + IN_LIST_SIZE]


class MySQLWarehouse:
    """All SQL used by the loader. Every value is passed as a %s parameter."""

    def __init__(self, conn, include_cache=False):
        self.conn = conn
        self.include_cache = include_cache   # True only with --live-cache (the table must exist)

    def _rows(self, sql, params):
        cur = self.conn.cursor()
        try:
            cur.execute(sql, params)
            return [tuple(_text(v) for v in row) for row in cur.fetchall()]
        finally:
            cur.close()

    def begin(self):
        self.conn.rollback()  # end any earlier read snapshot; this connection has nothing uncommitted

    def commit(self):
        self.conn.commit()

    def rollback(self):
        self.conn.rollback()

    def released_staging_ids(self, staging_ids):
        found = set()
        for part in _chunks(staging_ids):
            marks = ", ".join(["%s"] * len(part))
            found.update(r[0] for r in self._rows(
                f"SELECT staging_id FROM periodic_sales_data WHERE released = 1 AND staging_id IN ({marks})", part))
        return found

    def existing_facts(self, source_ids):
        found = {}
        for part in _chunks(source_ids):
            marks = ", ".join(["%s"] * len(part))
            found.update((sid, tid) for sid, tid in self._rows(
                f"SELECT source_record_id, transaction_id FROM Fact_Sales WHERE source_record_id IN ({marks})", part))
            if self.include_cache:          # a row waiting in Live_Cache must not be loaded again
                found.update((sid, tid) for sid, tid in self._rows(
                    f"SELECT source_record_id, transaction_id FROM {CACHE_TABLE} WHERE source_record_id IN ({marks})", part))
        return found

    def find_dimension(self, dim, business_keys):
        table, key_col, bk_col, attrs = DIMENSIONS[dim]
        cols = ", ".join([bk_col, key_col] + attrs)
        found = {}
        for part in _chunks(business_keys):
            marks = ", ".join(["%s"] * len(part))
            for row in self._rows(f"SELECT {cols} FROM {table} WHERE {bk_col} IN ({marks})", part):
                found[row[0]] = (row[1], tuple(row[2:]))
        return found

    def insert_dimension(self, dim, business_key, attributes):
        table, key_col, bk_col, attrs = DIMENSIONS[dim]
        cols = [bk_col] + attrs
        cur = self.conn.cursor()
        try:
            cur.execute(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
                        (business_key, *attributes))
            return cur.lastrowid
        finally:
            cur.close()

    def find_time_keys(self, keys):
        found = set()
        for part in _chunks(keys):
            marks = ", ".join(["%s"] * len(part))
            found.update(r[0] for r in self._rows(f"SELECT time_key FROM Dim_Time WHERE time_key IN ({marks})", part))
        return found

    def insert_time(self, row):
        cur = self.conn.cursor()
        try:
            cur.execute(f"INSERT INTO Dim_Time ({', '.join(DIM_TIME_COLUMNS)}) "
                        f"VALUES ({', '.join(['%s'] * len(DIM_TIME_COLUMNS))})", row)
        finally:
            cur.close()

    def insert_facts(self, rows, table="Fact_Sales"):
        if table not in ("Fact_Sales", CACHE_TABLE):
            raise ValueError(f"unknown target table {table!r}")
        cur = self.conn.cursor()
        try:
            cur.executemany(f"INSERT INTO {table} ({', '.join(FACT_COLUMNS)}) "
                            f"VALUES ({', '.join(['%s'] * len(FACT_COLUMNS))})", rows)
        finally:
            cur.close()

    # ------------------------------------------------------------ Section 16 bonus: Live_Cache
    def count(self, table):
        if table not in ("Fact_Sales", CACHE_TABLE):
            raise ValueError(f"unknown table {table!r}")
        self.conn.rollback()                      # fresh snapshot (REPEATABLE READ)
        return self._rows(f"SELECT COUNT(*) FROM {table}", ())[0][0]

    def _select_flush_ids(self, cur, limit):
        cur.execute(f"SELECT cache_id FROM {CACHE_TABLE} ORDER BY cache_id LIMIT %s FOR UPDATE", (limit,))
        return [r[0] for r in cur.fetchall()]

    def _copy_ids(self, cur, ids):
        cols = ", ".join(FACT_COLUMNS)
        marks = ", ".join(["%s"] * len(ids))
        cur.execute(f"INSERT INTO Fact_Sales ({cols}) SELECT {cols} FROM {CACHE_TABLE} c "
                    f"WHERE c.cache_id IN ({marks}) AND NOT EXISTS "
                    f"(SELECT 1 FROM Fact_Sales f WHERE f.source_record_id = c.source_record_id)", ids)
        return cur.rowcount

    def _delete_ids(self, cur, ids):
        cur.execute(f"DELETE FROM {CACHE_TABLE} WHERE cache_id IN ({', '.join(['%s'] * len(ids))})", ids)
        return cur.rowcount

    def flush_live_cache(self, limit=FLUSH_BATCH):
        """
        ONE transaction: lock the oldest `limit` cached rows, copy those not yet in Fact_Sales, delete
        exactly the locked rows, commit. Any error -> rollback: cache and Fact_Sales stay as they were.
        Returns (rows selected, rows copied into Fact_Sales, rows deleted from the cache).
        """
        cur = self.conn.cursor()
        try:
            self.conn.rollback()
            ids = self._select_flush_ids(cur, limit)
            if not ids:
                self.conn.rollback()
                return 0, 0, 0
            copied = self._copy_ids(cur, ids)
            deleted = self._delete_ids(cur, ids)
            if deleted != len(ids):
                raise RuntimeError(f"deleted {deleted} cached rows, expected {len(ids)}")
            self.conn.commit()
            return len(ids), copied, deleted
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()


# ------------------------------------------------------------------ the loader
class DWLoader:
    def __init__(self, warehouse, unmatched_log=DEFAULT_UNMATCHED_LOG):
        self.wh = warehouse
        self.unmatched_log = unmatched_log
        self.cache = {dim: {} for dim in DIMENSIONS}    # business key -> surrogate key (committed rows only)
        self.time_cache = set()                          # time_keys known to exist (committed)
        self.totals = {"batches": 0, "facts_inserted": 0, "already_loaded": 0, "unmatched_logged": 0,
                       "dimension_rows_inserted": {d: 0 for d in list(DIMENSIONS) + ["time"]},
                       "cache_inserted": 0, "cache_flushed": 0, "cache_deleted": 0}

    def load(self, records, target="fact"):
        """
        Load one batch in ONE transaction. Raises LoadError (batch rolled back) on any problem.
        target="fact": into Fact_Sales (the normal path). target="cache" (Section 16 bonus): Live
        (Online / NEAR_REAL_TIME) records only, into Live_Cache.
        """
        records = list(records)
        if target not in ("fact", "cache"):
            raise LoadError(f"unknown load target {target!r}")
        if target == "cache":
            if not getattr(self.wh, "include_cache", False):
                raise LoadError("Live_Cache is not enabled for this warehouse (run with --live-cache)")
            not_live = [r.source_record_id for r in records
                        if (r.sales_mode, r.processing_mode) != (cfg.ONLINE, cfg.PROCESSING_NEAR_REAL_TIME)]
            if not_live:
                raise LoadError(f"only Live (online) records may enter Live_Cache, e.g. {not_live[:3]}")
        if not records:
            return {"facts_inserted": 0, "already_loaded": 0, **({"cache_inserted": 0} if target == "cache" else {})}
        prepared = [consolidate(r) for r in records]
        ids = [p.source_record_id for p in prepared]
        if len(set(ids)) != len(ids):
            raise LoadError("the batch contains the same source_record_id twice")

        pending = {dim: {} for dim in DIMENSIONS}
        pending_time = set()
        inserted = {d: 0 for d in list(DIMENSIONS) + ["time"]}
        self.wh.begin()
        try:
            # periodic records only after their group was released (Section 5.3 / 7)
            staging_ids = [int(i[3:]) for i in ids if i.startswith("PE-")]
            if staging_ids:
                released = self.wh.released_staging_ids(staging_ids)
                not_released = sorted(set(staging_ids) - set(released))
                if not_released:
                    raise LoadError(f"{len(not_released)} periodic record(s) belong to groups not yet released, "
                                    f"e.g. staging_id {not_released[:5]}")

            # rows already in Fact_Sales (same source_record_id) are skipped, not loaded twice
            existing = self.wh.existing_facts(ids)
            for p in prepared:
                if p.source_record_id in existing and existing[p.source_record_id] != p.transaction_id:
                    raise LoadError(f"{p.source_record_id} already loaded with a different transaction_id")
            to_load = [p for p in prepared if p.source_record_id not in existing]

            # dimensions first (Section 7): find or insert, keys kept as pending until COMMIT
            keys = {}
            for dim in DIMENSIONS:
                wanted = {}
                for p in to_load:
                    bk, attrs = p.dims[dim]
                    if wanted.setdefault(bk, attrs) != attrs:
                        raise LoadError(f"{dim} {bk!r} has two different attribute sets in one batch")
                missing = [bk for bk in wanted if bk not in self.cache[dim]]
                found = self.wh.find_dimension(dim, missing) if missing else {}
                for bk in missing:
                    expected = tuple(str(a) for a in wanted[bk])
                    if bk in found:
                        key, stored = found[bk]
                        if tuple(str(a) for a in stored) != expected:
                            raise LoadError(f"{dim} {bk!r} exists with different attributes {stored} "
                                            f"(expected {wanted[bk]})")
                    else:
                        key = self.wh.insert_dimension(dim, bk, wanted[bk])
                        inserted[dim] += 1
                    pending[dim][bk] = key
                keys[dim] = {**self.cache[dim], **pending[dim]}

            needed_time = {p.time_key for p in to_load} - self.time_cache
            present = self.wh.find_time_keys(needed_time) if needed_time else set()
            event_times = {r.source_record_id: r.event_time for r in records}
            for p in to_load:
                tk = p.time_key
                if tk in needed_time and tk not in present and tk not in pending_time:
                    parts = time_parts(event_times[p.source_record_id])
                    self.wh.insert_time(tuple(parts[c] for c in DIM_TIME_COLUMNS))
                    inserted["time"] += 1
                    pending_time.add(tk)
            pending_time |= present

            # facts: one row per record, surrogate keys only
            rows = [(p.source_record_id, p.transaction_id,
                     keys["customer"][p.dims["customer"][0]], keys["product"][p.dims["product"][0]],
                     keys["supplier"][p.dims["supplier"][0]], keys["store"][p.dims["store"][0]],
                     p.time_key, p.quantity, p.revenue, p.sales_mode, p.processing_mode) for p in to_load]
            if rows:
                if target == "cache":
                    self.wh.insert_facts(rows, CACHE_TABLE)
                else:
                    self.wh.insert_facts(rows)
            self.wh.commit()
        except Exception as e:
            self.wh.rollback()
            if isinstance(e, LoadError):
                raise
            raise LoadError(f"batch of {len(records)} records rolled back: {e}") from e

        # only now (after COMMIT) do the new keys become trusted
        for dim in DIMENSIONS:
            self.cache[dim].update(pending[dim])
        self.time_cache |= pending_time
        self.totals["batches"] += 1
        self.totals["cache_inserted" if target == "cache" else "facts_inserted"] += len(rows)
        self.totals["already_loaded"] += len(prepared) - len(to_load)
        for d, n in inserted.items():
            self.totals["dimension_rows_inserted"][d] += n
        result = {"facts_inserted": 0 if target == "cache" else len(rows),
                  "already_loaded": len(prepared) - len(to_load),
                  "dimension_rows_inserted": inserted}
        if target == "cache":                       # the fact path returns exactly what it always returned
            result["cache_inserted"] = len(rows)
        return result

    # ------------------------------------------------------------ Section 16 bonus
    def flush_cache(self, batch=FLUSH_BATCH):
        """Copy up to `batch` cached Live rows into Fact_Sales and delete them, atomically."""
        try:
            selected, copied, deleted = self.wh.flush_live_cache(batch)
        except Exception as e:
            raise LoadError(f"Live_Cache flush rolled back: {e}") from e
        self.totals["cache_flushed"] += copied
        self.totals["cache_deleted"] += deleted
        return {"selected": selected, "copied": copied, "deleted": deleted}

    def cache_pending(self):
        return self.wh.count(CACHE_TABLE)

    def fact_count(self):
        return self.wh.count("Fact_Sales")

    def log_unmatched(self, records):
        """Append unmatched records to the CSV log. They are never loaded into Fact_Sales."""
        records = list(records)
        if not records:
            return 0
        for r in records:
            if r.fully_enriched or not r.unmatched_reason:
                raise LoadError(f"{r.source_record_id} is not an unmatched record")
        os.makedirs(os.path.dirname(self.unmatched_log), exist_ok=True)
        new_file = not os.path.exists(self.unmatched_log) or os.path.getsize(self.unmatched_log) == 0
        logged_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with open(self.unmatched_log, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if new_file:
                w.writerow(UNMATCHED_LOG_COLUMNS)
            for r in records:
                w.writerow([r.source_record_id, r.transaction_id, r.customer_id, r.product_id,
                            r.unmatched_reason, logged_at])
        self.totals["unmatched_logged"] += len(records)
        return len(records)
