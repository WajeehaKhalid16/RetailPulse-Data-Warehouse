"""DW loader tests (no MySQL): consolidation, surrogate keys, transactions, duplicates, unmatched log."""
import copy
import csv
import os
import sys
from datetime import datetime
from decimal import Decimal

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Mesh-Join"))
import config as cfg  # noqa: E402
import dw_loader as dl  # noqa: E402
from master_data import store_id_for  # noqa: E402
from meshjoin import CUSTOMER_ATTRIBUTES, SalesRecord  # noqa: E402
from time_dimension import DIM_TIME_COLUMNS, time_parts, time_rows  # noqa: E402


# ------------------------------------------------------------------ fake warehouse (same rules as the schema)
class FakeWarehouse:
    """
    In-memory stand-in for MySQLWarehouse. Enforces UNIQUE business keys (exact, case-sensitive),
    UNIQUE source_record_id, foreign keys, and all-or-nothing transactions. Surrogate keys start at
    101 so they can never be confused with business ids.
    """

    def __init__(self, stores=None, suppliers=True, released=(), time_days=None):
        self.state = {"dims": {d: {} for d in dl.DIMENSIONS}, "time": {}, "facts": {}, "next": {d: 101 for d in dl.DIMENSIONS}}
        for sid, (name, city) in (stores or cfg.STORES).items():
            self._add_dim(self.state, "store", sid, (name, city))
        if suppliers:
            for sup_id, sup_name in cfg.SUPPLIERS:
                self._add_dim(self.state, "supplier", sup_id, (sup_name,))
        for row in time_rows(*(time_days or (datetime(2010, 12, 1).date(), datetime(2010, 12, 2).date()))):
            self.state["time"][row[0]] = row
        self.released = set(released)
        self.work = None
        self.fail_at = None
        self.calls = []

    @staticmethod
    def _add_dim(state, dim, bk, attrs):
        if bk in state["dims"][dim]:
            raise RuntimeError(f"Duplicate entry {bk!r} for UNIQUE key on {dim}")
        key = state["next"][dim]
        state["next"][dim] += 1          # like AUTO_INCREMENT, not reused after rollback
        state["dims"][dim][bk] = (key, tuple(attrs))
        return key

    def _maybe_fail(self, step):
        self.calls.append(step)
        if self.fail_at == step:
            raise RuntimeError(f"simulated failure in {step}")

    def begin(self):
        self.work = copy.deepcopy(self.state)

    def commit(self):
        self._maybe_fail("commit")
        self.work["next"] = self.work["next"]
        self.state, self.work = self.work, None

    def rollback(self):
        if self.work is not None:
            self.state["next"] = self.work["next"]   # auto-increment values are not given back
        self.work = None

    def released_staging_ids(self, ids):
        self._maybe_fail("released")
        return {i for i in ids if i in self.released}

    def existing_facts(self, ids):
        self._maybe_fail("existing")
        return {i: self.work["facts"][i][1] for i in ids if i in self.work["facts"]}

    def find_dimension(self, dim, bks):
        self._maybe_fail(f"find_{dim}")
        return {bk: self.work["dims"][dim][bk] for bk in bks if bk in self.work["dims"][dim]}

    def insert_dimension(self, dim, bk, attrs):
        self._maybe_fail(f"insert_{dim}")
        return self._add_dim(self.work, dim, bk, attrs)

    def find_time_keys(self, keys):
        self._maybe_fail("find_time")
        return {k for k in keys if k in self.work["time"]}

    def insert_time(self, row):
        self._maybe_fail("insert_time")
        if row[0] in self.work["time"]:
            raise RuntimeError("Duplicate time_key")
        self.work["time"][row[0]] = row

    def insert_facts(self, rows):
        self._maybe_fail("insert_facts")
        keys_by_dim = {d: {k for k, _ in self.work["dims"][d].values()} for d in dl.DIMENSIONS}
        for row in rows:
            fact = dict(zip(dl.FACT_COLUMNS, row))
            if fact["source_record_id"] in self.work["facts"]:
                raise RuntimeError("Duplicate entry for uq_fact_source_record")
            for d in dl.DIMENSIONS:
                if fact[f"{d}_key"] not in keys_by_dim[d]:
                    raise RuntimeError(f"foreign key fails: {d}_key {fact[d + '_key']}")
            if fact["time_key"] not in self.work["time"]:
                raise RuntimeError("foreign key fails: time_key")
            self.work["facts"][fact["source_record_id"]] = row

    # helpers for assertions
    def facts(self):
        return [dict(zip(dl.FACT_COLUMNS, r)) for r in self.state["facts"].values()]

    def key(self, dim, bk):
        return self.state["dims"][dim][bk][0]


_n = {"i": 0}


def make(customer_id="17850", product_id="85123A", mode=cfg.ONLINE, sid=None, qty=6, price="2.550",
         when=datetime(2010, 12, 1, 8, 26), tid=None, processing=None):
    _n["i"] += 1
    n = sid if sid is not None else _n["i"]
    online = mode == cfg.ONLINE
    r = SalesRecord(f"{'ON' if online else 'PE'}-{n}", tid or f"5{n:05d}", customer_id, product_id, qty,
                    Decimal(price), when, mode,
                    processing or (cfg.PROCESSING_NEAR_REAL_TIME if online else cfg.PROCESSING_PERIODIC))
    r.customer = dict(zip(CUSTOMER_ATTRIBUTES, ["Male", "26-35", "Clerk", "A", "1", "Single"]))
    r.product = {"product_name": f"NAME {product_id}", "product_category": "Toys",
                 "supplier_id": "SUP02", "supplier_name": "Atlantic Gifts Ltd"}
    r.customer_matches = r.product_matches = 1
    return r


def loader(wh=None, tmp_path=None):
    wh = wh or FakeWarehouse()
    log = os.path.join(str(tmp_path), "logs", "unmatched_records.csv") if tmp_path else dl.DEFAULT_UNMATCHED_LOG
    return wh, dl.DWLoader(wh, unmatched_log=log)


# ------------------------------------------------------------------ revenue
@pytest.mark.parametrize("qty, price, expected", [(6, "2.550", "15.300"), (3, "0.001", "0.003"),
                                                  (80995, "2.080", "168469.600"), (1, "8142.750", "8142.750")])
def test_revenue_is_exact_decimal(qty, price, expected):
    assert dl.revenue_of(qty, Decimal(price)) == Decimal(expected)
    assert str(dl.revenue_of(qty, Decimal(price))) == expected


def test_float_price_rejected():
    r = make()
    r.unit_price = 2.55
    with pytest.raises(dl.LoadError):
        dl.consolidate(r)


# ------------------------------------------------------------------ online and periodic records
def test_online_record_loads_with_store_1_and_near_real_time():
    wh, ld = loader()
    r = make(mode=cfg.ONLINE)
    assert ld.load([r]) ["facts_inserted"] == 1
    f = wh.facts()[0]
    assert f["store_key"] == wh.key("store", 1)
    assert (f["sales_mode"], f["processing_mode"]) == ("Online", "NEAR_REAL_TIME")
    assert f["revenue"] == Decimal("15.300") and f["quantity"] == 6 and f["transaction_id"] == r.transaction_id


def test_periodic_record_loads_with_md5_store_and_periodic_mode():
    wh = FakeWarehouse(released={7})
    wh, ld = loader(wh)
    r = make(mode=cfg.PERIODIC, sid=7, tid="536370")
    ld.load([r])
    f = wh.facts()[0]
    expected_store = store_id_for("536370", cfg.PERIODIC)
    assert 2 <= expected_store <= 5
    assert f["store_key"] == wh.key("store", expected_store)
    assert (f["sales_mode"], f["processing_mode"]) == ("Periodic", "PERIODIC")


def test_periodic_record_of_unreleased_group_is_refused():
    wh = FakeWarehouse(released={1})
    wh, ld = loader(wh)
    with pytest.raises(dl.LoadError, match="not yet released"):
        ld.load([make(mode=cfg.PERIODIC, sid=1), make(mode=cfg.PERIODIC, sid=2)])
    assert wh.facts() == [] and wh.state["dims"]["customer"] == {}


def test_mixed_online_and_periodic_batch():
    wh = FakeWarehouse(released={10, 11})
    wh, ld = loader(wh)
    batch = [make(mode=cfg.ONLINE), make(mode=cfg.PERIODIC, sid=10), make(mode=cfg.PERIODIC, sid=11)]
    assert ld.load(batch)["facts_inserted"] == 3
    assert sorted(f["processing_mode"] for f in wh.facts()) == ["NEAR_REAL_TIME", "PERIODIC", "PERIODIC"]


# ------------------------------------------------------------------ one fact per line item, duplicates
def test_one_fact_per_record_never_aggregated():
    wh, ld = loader()
    same = [make(tid="536365", customer_id="17850", product_id="85123A", qty=6) for _ in range(3)]
    other = make(tid="536365", customer_id="17850", product_id="71053", qty=2)
    ld.load(same + [other])
    facts = wh.facts()
    assert len(facts) == 4                                   # 3 identical-looking rows stay 3 rows
    assert sorted(f["quantity"] for f in facts) == [2, 6, 6, 6]
    assert len({f["source_record_id"] for f in facts}) == 4


def test_reloading_same_records_is_skipped():
    wh, ld = loader()
    batch = [make(), make()]
    ld.load(batch)
    again = ld.load(batch)
    assert again == {"facts_inserted": 0, "already_loaded": 2, "dimension_rows_inserted": again["dimension_rows_inserted"]}
    assert len(wh.facts()) == 2 and ld.totals["already_loaded"] == 2


def test_same_source_id_with_other_transaction_is_an_error():
    wh, ld = loader()
    ld.load([make(sid=5, tid="500001")])
    with pytest.raises(dl.LoadError, match="different transaction_id"):
        ld.load([make(sid=5, tid="999999")])


def test_same_source_id_twice_in_one_batch_rejected():
    wh, ld = loader()
    with pytest.raises(dl.LoadError):
        ld.load([make(sid=3), make(sid=3)])


# ------------------------------------------------------------------ surrogate keys
def test_fact_uses_surrogate_keys_not_business_ids():
    stores = {sid: v for sid, v in cfg.STORES.items()}
    wh = FakeWarehouse(stores=stores)
    wh, ld = loader(wh)
    r = make(customer_id="17850", product_id="85123A")
    ld.load([r])
    f = wh.facts()[0]
    assert f["customer_key"] == wh.key("customer", "17850") != 17850
    assert f["product_key"] == wh.key("product", "85123A")
    assert f["supplier_key"] == wh.key("supplier", "SUP02")
    assert f["store_key"] == wh.key("store", 1) and f["store_key"] >= 101   # store_key looked up, not = store_id
    assert f["time_key"] == 2010120108


def test_product_ids_case_sensitive():
    wh, ld = loader()
    ld.load([make(product_id="85123A"), make(product_id="85123a")])
    assert wh.key("product", "85123A") != wh.key("product", "85123a")
    assert {f["product_key"] for f in wh.facts()} == {wh.key("product", "85123A"), wh.key("product", "85123a")}


def test_dimension_rows_inserted_once_then_cached():
    wh, ld = loader()
    ld.load([make(customer_id="12346"), make(customer_id="12346")])
    first = ld.totals["dimension_rows_inserted"]["customer"]
    ld.load([make(customer_id="12346")])
    assert first == 1 and ld.totals["dimension_rows_inserted"]["customer"] == 1
    assert len(wh.state["dims"]["customer"]) == 1
    assert wh.calls.count("find_customer") == 1                 # second batch served from the cache


def test_existing_dimension_row_is_reused():
    wh = FakeWarehouse()
    wh.begin()
    wh._add_dim(wh.work, "customer", "17850", ("Male", "26-35", "Clerk", "A", "1", "Single"))
    wh.commit()
    wh, ld = loader(wh)
    ld.load([make(customer_id="17850")])
    assert len(wh.state["dims"]["customer"]) == 1 and ld.totals["dimension_rows_inserted"]["customer"] == 0


def test_existing_dimension_row_with_other_attributes_is_an_error():
    wh = FakeWarehouse()
    wh.begin()
    wh._add_dim(wh.work, "customer", "17850", ("Female", "26-35", "Clerk", "A", "1", "Single"))
    wh.commit()
    wh, ld = loader(wh)
    with pytest.raises(dl.LoadError, match="different attributes"):
        ld.load([make(customer_id="17850")])
    assert wh.facts() == []


def test_store_not_in_dimension_is_inserted_from_config():
    wh = FakeWarehouse(stores={})
    wh, ld = loader(wh)
    ld.load([make()])
    assert wh.state["dims"]["store"][1][1] == ("Online", "Web")


# ------------------------------------------------------------------ time dimension
def test_same_hour_on_two_dates_gives_two_time_keys():
    wh, ld = loader()
    a = make(when=datetime(2010, 12, 1, 8, 5))
    b = make(when=datetime(2010, 12, 2, 8, 50))
    ld.load([a, b])
    keys = {f["source_record_id"]: f["time_key"] for f in wh.facts()}
    assert keys[a.source_record_id] == 2010120108 and keys[b.source_record_id] == 2010120208


def test_missing_time_row_is_inserted_with_all_parts():
    wh, ld = loader()
    when = datetime(2011, 7, 2, 14, 30)                          # not preloaded in the fake (Saturday)
    ld.load([make(when=when)])
    row = dict(zip(DIM_TIME_COLUMNS, wh.state["time"][2011070214]))
    assert row == time_parts(when)
    assert (row["day_type"], row["season"], row["half_year"], row["quarter"]) == ("Weekend", "Summer", "H2", 3)
    assert ld.totals["dimension_rows_inserted"]["time"] == 1


# ------------------------------------------------------------------ modes and record integrity
def test_processing_mode_kept_exactly_and_bad_pairs_rejected():
    wh, ld = loader()
    for bad in (make(mode=cfg.ONLINE, processing=cfg.PROCESSING_PERIODIC),
                make(mode=cfg.PERIODIC, processing=cfg.PROCESSING_NEAR_REAL_TIME),
                make(mode=cfg.ONLINE, processing="SHED_RECOVERED")):
        with pytest.raises(dl.LoadError, match="invalid"):
            ld.load([bad])
    wrong_prefix = make(mode=cfg.ONLINE)
    wrong_prefix.source_record_id = "PE-1"
    with pytest.raises(dl.LoadError, match="prefix"):
        ld.load([wrong_prefix])
    assert wh.facts() == []


def test_record_fields_not_changed_by_loading():
    wh, ld = loader()
    r = make()
    before = copy.deepcopy(r.__dict__)
    ld.load([r])
    assert r.__dict__ == before


def test_incomplete_record_rejected():
    wh, ld = loader()
    r = make()
    r.product_matches = 0
    with pytest.raises(dl.LoadError, match="not fully enriched"):
        ld.load([r])


# ------------------------------------------------------------------ transactions and cache
@pytest.mark.parametrize("step", ["existing", "find_customer", "insert_customer", "insert_product",
                                  "find_time", "insert_time", "insert_facts", "commit"])
def test_failure_rolls_back_whole_batch_and_keeps_cache_clean(step):
    wh, ld = loader()
    batch = [make(customer_id="12346", when=datetime(2011, 3, 3, 9)), make(customer_id="12347")]
    wh.fail_at = step
    with pytest.raises(dl.LoadError):
        ld.load(batch)
    assert wh.facts() == [] and wh.state["dims"]["customer"] == {} and wh.state["dims"]["product"] == {}
    assert 2011030309 not in wh.state["time"]
    assert all(not c for c in ld.cache.values()) and ld.time_cache == set()
    assert ld.totals["facts_inserted"] == 0
    wh.fail_at = None                                            # the caller still has the batch: retry
    assert ld.load(batch)["facts_inserted"] == 2
    assert len(wh.state["dims"]["customer"]) == 2


# ------------------------------------------------------------------ unmatched log
def test_unmatched_records_logged_not_loaded(tmp_path):
    wh, ld = loader(tmp_path=tmp_path)
    r = make(product_id="85123a")
    r.product, r.product_matches = None, 0
    r.unmatched_reason = "product_id '85123a' not in product master data"
    with pytest.raises(dl.LoadError):
        ld.load([r])
    assert ld.log_unmatched([r]) == 1 and ld.log_unmatched([r]) == 1
    with open(ld.unmatched_log, encoding="utf-8") as f:
        rows = list(csv.reader(f))
    assert rows[0] == dl.UNMATCHED_LOG_COLUMNS
    assert len(rows) == 3                                        # one header, then appended rows
    assert rows[1][:5] == [r.source_record_id, r.transaction_id, "17850", "85123a", r.unmatched_reason]
    assert datetime.strptime(rows[1][5], "%Y-%m-%d %H:%M:%S")
    assert wh.facts() == []


def test_log_unmatched_refuses_enriched_record(tmp_path):
    wh, ld = loader(tmp_path=tmp_path)
    with pytest.raises(dl.LoadError):
        ld.log_unmatched([make()])


def test_default_log_location():
    assert dl.DEFAULT_UNMATCHED_LOG.endswith(os.path.join("logs", "unmatched_records.csv"))


# ------------------------------------------------------------------ SQL is parameterized
class RecordingCursor:
    def __init__(self, log):
        self.log, self.lastrowid = log, 555

    def execute(self, sql, params=()):
        self.log.append((sql, tuple(params)))

    def executemany(self, sql, rows):
        self.log.append((sql, list(rows)))

    def fetchall(self):
        return []

    def close(self):
        pass


class RecordingConn:
    def __init__(self):
        self.log = []

    def cursor(self):
        return RecordingCursor(self.log)

    def commit(self):
        pass

    def rollback(self):
        pass


def test_mysql_warehouse_uses_parameters_only():
    conn = RecordingConn()
    wh = dl.MySQLWarehouse(conn)
    wh.find_dimension("product", ["85123A", "x'); DROP TABLE Fact_Sales; --"])
    key = wh.insert_dimension("customer", "17850", ("Male", "26-35", "Clerk", "A", "1", "Single"))
    wh.insert_facts([("ON-1", "536365", 1, 2, 3, 4, 2010120108, 6, Decimal("15.300"), "Online", "NEAR_REAL_TIME")])
    assert key == 555
    for sql, params in conn.log:
        assert "85123A" not in sql and "17850" not in sql and "DROP" not in sql and "%s" in sql
    assert "WHERE product_id IN (%s, %s)" in conn.log[0][0]
    assert conn.log[2][0].startswith("INSERT INTO Fact_Sales (source_record_id, transaction_id, customer_key")
