"""Fakes shared by the Phase 7 tests (no MySQL, no real waiting). Not a test module itself."""
import os
import sys
import threading
import time
from datetime import datetime, timedelta
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Mesh-Join"))
import config as cfg  # noqa: E402
import meshjoin as mj  # noqa: E402
from dw_loader import LoadError  # noqa: E402
from load_shedding import check_sheddable  # noqa: E402
from stream_buffer import StreamBuffer  # noqa: E402

CUSTOMERS = [f"C{i}" for i in range(10)]
PRODUCTS = [f"P{i}" for i in range(10)]


class FakeClock:
    """Virtual time: sleep() moves time forward at once. Used by one thread at a time."""

    def __init__(self, start=0.0):
        self.t = float(start)
        self.lock = threading.Lock()

    def now(self):
        with self.lock:
            return self.t

    def sleep(self, seconds):
        with self.lock:
            self.t += max(0.0, seconds)
        time.sleep(0)


class FakePartitionSource:
    """Master Data pages (tests only)."""

    def __init__(self, rows, page_size=3):
        self.rows = sorted(rows)
        self.page_size = page_size
        self.partition_count = -(-len(self.rows) // page_size)

    def read_partition(self, k):
        return self.rows[k * self.page_size:(k + 1) * self.page_size]


def make_join(capacity=1000, chunk=500):
    buf = StreamBuffer(capacity)
    customers = FakePartitionSource([(c, "Male", "26-35", "Clerk", "A", "1", "Single") for c in CUSTOMERS])
    products = FakePartitionSource([(p, f"NAME {p}", "Toys", "SUP01", "Northwind Supplies") for p in PRODUCTS])
    return buf, mj.MeshJoin(buf, customers, products, chunk_size=chunk)


def staging_rows(group_sizes, first_id=1):
    """{release_hour: [staging row dicts]} like periodic_sales_data, carts of up to 3 rows."""
    groups, sid = {}, first_id
    for hour, size in enumerate(group_sizes):
        rows = []
        for _ in range(size):
            rows.append({"staging_id": sid, "transaction_id": f"S{sid // 3}", "customer_id": CUSTOMERS[sid % 10],
                         "product_id": PRODUCTS[sid % 7], "quantity": 1 + sid % 4, "unit_price": Decimal("2.550"),
                         "event_time": datetime(2010, 12, 1, 8) + timedelta(minutes=sid)})
            sid += 1
        groups[hour] = rows
    return groups


def periodic_records(n, first_id=1):
    return [mj.periodic_record(r) for rows in staging_rows([n], first_id).values() for r in rows]


def online_records(n, first_line=1):
    return [mj.online_record(i, {"transaction_id": f"T{i}", "customer_id": CUSTOMERS[i % 10],
                                 "product_id": PRODUCTS[i % 7], "quantity": str(1 + i % 3),
                                 "unit_price": "1.25", "event_time": "2010-12-01 09:00:00"})
            for i in range(first_line, first_line + n)]


def write_online_csv(path, n):
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write(",".join(cfg.ONLINE_FILE_COLUMNS) + "\n")
        for i in range(1, n + 1):
            f.write(f"T{i},{CUSTOMERS[i % 10]},{PRODUCTS[i % 7]},{1 + i % 3},1.25,2010-12-01 09:00:00,Online\n")
    return path


class FakeLoader:
    """Stands in for DWLoader: remembers loaded source ids (like Fact_Sales' unique key)."""

    def __init__(self, fail_times=0):
        self.loaded = {}
        self.order = []
        self.unmatched = []
        self.fail_times = fail_times
        self.lock = threading.Lock()

    def load(self, records):
        with self.lock:
            if self.fail_times > 0:
                self.fail_times -= 1
                raise LoadError("simulated database failure")
            inserted = 0
            for r in records:
                assert r.fully_enriched, r.source_record_id
                if r.source_record_id not in self.loaded:
                    self.loaded[r.source_record_id] = r
                    self.order.append(r.source_record_id)
                    inserted += 1
            return {"facts_inserted": inserted, "already_loaded": len(records) - inserted}

    def log_unmatched(self, records):
        self.unmatched.extend(records)
        return len(records)


class FakeStaging:
    def __init__(self, groups):
        self.groups = groups
        self.released = set()
        self.lock = threading.Lock()

    def next_unreleased_hour(self):
        with self.lock:
            left = [h for h in self.groups if h not in self.released]
            return min(left) if left else None

    def released_group_count(self):
        return len(self.released)

    def release_group(self, hour):
        with self.lock:
            if hour in self.released:
                raise AssertionError(f"group {hour} extracted twice")
            self.released.add(hour)
            return [dict(r) for r in self.groups[hour]]

    def released_rows(self):
        return [r for h in sorted(self.released) for r in self.groups[h]]


class FakeShedStore:
    """shed_table in memory. Shed rows are never deleted; recovered rows are flagged."""

    def __init__(self, loader=None, staging=None):
        self.rows = []
        self.next_id = 1
        self.fail_shed = False
        self.loader, self.staging = loader, staging
        self.lock = threading.Lock()
        self.calls = []

    def shed(self, records, shed_mode):
        records = list(records)
        for r in records:
            check_sheddable(r)
        with self.lock:
            self.calls.append(("shed", len(records)))
            if self.fail_shed:
                raise RuntimeError("simulated shed_table failure")
            ids = {row["record"].source_record_id for row in self.rows}
            for r in records:
                assert r.source_record_id not in ids, "unique source_record_id violated"
                self.rows.append({"shed_id": self.next_id, "record": r, "shed_mode": shed_mode,
                                  "recovered": 0, "recovered_time": None})
                self.next_id += 1
        return len(records)

    def fetch_unrecovered(self, after_shed_id, limit):
        with self.lock:
            out = [(row["shed_id"], mj.SalesRecord(**{k: getattr(row["record"], k) for k in
                                                      ("source_record_id", "transaction_id", "customer_id",
                                                       "product_id", "quantity", "unit_price", "event_time",
                                                       "sales_mode", "processing_mode")}))
                   for row in self.rows if row["recovered"] == 0 and row["shed_id"] > after_shed_id]
            return out[:limit]

    def mark_recovered(self, source_ids):
        ids = set(source_ids)
        with self.lock:
            n = 0
            for row in self.rows:
                if row["recovered"] == 0 and row["record"].source_record_id in ids:
                    row["recovered"], row["recovered_time"] = 1, "now"
                    n += 1
            return n

    def pending_count(self):
        with self.lock:
            return sum(1 for row in self.rows if row["recovered"] == 0)

    def totals(self):
        with self.lock:
            return {"shed_peak": sum(1 for r in self.rows if r["shed_mode"] == "peak"),
                    "shed_non_peak": sum(1 for r in self.rows if r["shed_mode"] != "peak"),
                    "recovered": sum(r["recovered"] for r in self.rows)}

    # restart checks
    def loaded_online_ids(self):
        return {i for i in self.loader.loaded if i.startswith("ON-")}

    def resync_flags(self):
        marked = reset = 0
        for row in self.rows:
            loaded = row["record"].source_record_id in self.loader.loaded
            if row["recovered"] == 0 and loaded:
                row["recovered"], marked = 1, marked + 1
            elif row["recovered"] == 1 and not loaded:
                row["recovered"], reset = 0, reset + 1
        return marked, reset

    def orphan_released_rows(self):
        shed_ids = {row["record"].source_record_id for row in self.rows}
        return [r for r in self.staging.released_rows()
                if f"PE-{r['staging_id']}" not in self.loader.loaded and f"PE-{r['staging_id']}" not in shed_ids]
