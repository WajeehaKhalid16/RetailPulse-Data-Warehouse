"""Section 16 bonus (Live_Cache) tests - no MySQL. The real DWLoader runs on an in-memory warehouse that
enforces the same unique keys and transactions as MySQL; MESHJOIN/threads use the Phase 7 fakes."""
import os
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Mesh-Join"))
import config as cfg  # noqa: E402
import dw_loader as dl  # noqa: E402
import load_shedding as ls  # noqa: E402
import phase7_fakes as f7  # noqa: E402
from meshjoin_thread import MeshJoinThread  # noqa: E402
from pipeline import Pipeline  # noqa: E402
from run_control import RunControl, parse_run_options  # noqa: E402
from stream_buffer import ONLINE_LANE, PERIODIC_LANE  # noqa: E402
from test_dw import FakeWarehouse, make  # noqa: E402


class FakeCacheWarehouse(FakeWarehouse):
    """FakeWarehouse + a Live_Cache table inside the same all-or-nothing transactions."""
    include_cache = True

    def __init__(self, **kw):
        super().__init__(**kw)
        self.state["cache"] = {}                        # source_record_id -> row, in insertion (cache_id) order
        self.fail_flush = None

    def existing_facts(self, ids):
        found = super().existing_facts(ids)
        found.update({i: self.work["cache"][i][1] for i in ids if i in self.work["cache"]})
        return found

    def insert_facts(self, rows, table="Fact_Sales"):
        if table == "Fact_Sales":
            return super().insert_facts(rows)
        assert table == dl.CACHE_TABLE
        self._maybe_fail("insert_cache")
        for row in rows:
            sid = row[0]
            if sid in self.work["cache"]:
                raise RuntimeError("Duplicate entry for uq_cache_source_record")
            if (row[9], row[10]) != ("Online", "NEAR_REAL_TIME"):
                raise RuntimeError("check constraint ck_cache_sales_mode violated")
            self.work["cache"][sid] = row

    def count(self, table):
        return len(self.state["facts"] if table == "Fact_Sales" else self.state["cache"])

    def flush_live_cache(self, limit):
        self.begin()
        try:
            ids = list(self.work["cache"])[:limit]
            copied = 0
            for sid in ids:
                if sid not in self.work["facts"]:
                    self.work["facts"][sid] = self.work["cache"][sid]
                    copied += 1
            if self.fail_flush == "after_copy":
                raise RuntimeError("simulated failure after the copy, before the delete")
            for sid in ids:
                del self.work["cache"][sid]
            self.commit()
            return len(ids), copied, len(ids)
        except Exception:
            self.rollback()
            raise


def cache_loader(released=()):
    wh = FakeCacheWarehouse(released=set(released))
    return wh, dl.DWLoader(wh)


# ------------------------------------------------------------------ loader: cache target
def test_live_records_go_to_cache_not_fact():
    wh, ld = cache_loader()
    res = ld.load([make(sid=1), make(sid=2)], target="cache")
    assert res["cache_inserted"] == 2 and res["facts_inserted"] == 0
    assert list(wh.state["cache"]) == ["ON-1", "ON-2"] and wh.state["facts"] == {}
    assert ld.cache_pending() == 2 and ld.fact_count() == 0


def test_periodic_records_never_enter_cache():
    wh, ld = cache_loader(released={7})
    with pytest.raises(dl.LoadError, match="only Live"):
        ld.load([make(sid=3), make(mode=cfg.PERIODIC, sid=7)], target="cache")
    assert wh.state["cache"] == {} and wh.state["facts"] == {}
    ld.load([make(mode=cfg.PERIODIC, sid=7)])                       # periodic: direct path still works
    assert list(wh.state["facts"]) == ["PE-7"]


def test_cache_target_needs_live_cache_enabled():
    ld = dl.DWLoader(FakeWarehouse())
    with pytest.raises(dl.LoadError, match="not enabled"):
        ld.load([make(sid=1)], target="cache")


def test_fact_path_result_unchanged():
    wh, ld = cache_loader()
    res = ld.load([make(sid=1)])
    assert set(res) == {"facts_inserted", "already_loaded", "dimension_rows_inserted"}


def test_no_duplicates_across_cache_and_fact():
    wh, ld = cache_loader()
    batch = [make(sid=1), make(sid=2)]
    ld.load(batch, target="cache")
    assert ld.load(batch, target="cache")["cache_inserted"] == 0            # already cached
    assert ld.load(batch)["facts_inserted"] == 0                            # cached rows count as loaded
    ld.flush_cache(500)
    assert ld.load(batch, target="cache")["cache_inserted"] == 0            # now in Fact_Sales
    assert sorted(wh.state["facts"]) == ["ON-1", "ON-2"] and wh.state["cache"] == {}


def test_flush_moves_oldest_first_in_batches_and_deletes_only_moved():
    wh, ld = cache_loader()
    ld.load([make(sid=i) for i in range(1, 8)], target="cache")
    r = ld.flush_cache(3)
    assert r == {"selected": 3, "copied": 3, "deleted": 3}
    assert sorted(wh.state["facts"]) == ["ON-1", "ON-2", "ON-3"] and list(wh.state["cache"]) == ["ON-4", "ON-5", "ON-6", "ON-7"]
    assert ld.flush_cache(3)["deleted"] == 3 and ld.flush_cache(3)["deleted"] == 1 and ld.flush_cache(3)["deleted"] == 0
    assert len(wh.state["facts"]) == 7 and wh.state["cache"] == {}
    assert ld.totals["cache_flushed"] == 7


def test_flush_failure_rolls_back_copy_and_delete():
    wh, ld = cache_loader()
    ld.load([make(sid=i) for i in range(1, 5)], target="cache")
    wh.fail_flush = "after_copy"
    with pytest.raises(dl.LoadError, match="rolled back"):
        ld.flush_cache(500)
    assert len(wh.state["cache"]) == 4 and wh.state["facts"] == {}          # nothing lost, nothing duplicated
    wh.fail_flush = None
    assert ld.flush_cache(500)["copied"] == 4
    assert len(wh.state["facts"]) == 4 and wh.state["cache"] == {}


def test_flush_skips_row_already_in_fact_but_still_deletes_it():
    wh, ld = cache_loader()
    ld.load([make(sid=1), make(sid=2)], target="cache")
    row = wh.state["cache"]["ON-1"]
    wh.state["facts"]["ON-1"] = row                                         # e.g. left by an interrupted run
    r = ld.flush_cache(500)
    assert r == {"selected": 2, "copied": 1, "deleted": 2}
    assert sorted(wh.state["facts"]) == ["ON-1", "ON-2"] and wh.state["cache"] == {}


# ------------------------------------------------------------------ MeshJoinThread: routing and flushing
def make_thread(mode="peak", live_cache=True, released=(), capacity=50, chunk=10, loader=None):
    control = RunControl(speed_mode=mode)
    buf, join = f7.make_join(capacity, chunk)
    if loader is None:
        wh, loader = cache_loader(released)
    store = f7.FakeShedStore()
    t = MeshJoinThread(control, buf, join, loader, store, clock=f7.FakeClock(), retry_wait=0,
                       live_cache=live_cache, flush_batch=500)
    return control, buf, t, loader


def run_idle(t, limit=2000):
    for _ in range(limit):
        if not t.iteration():
            return
    raise AssertionError("not idle")


def test_routing_online_to_cache_periodic_direct_and_no_flush_in_peak():
    online = f7.online_records(12)
    periodic = f7.periodic_records(8)
    control, buf, t, ld = make_thread(released={int(r.source_record_id[3:]) for r in periodic})
    for r in online:
        buf.put(r, ONLINE_LANE)
    for r in periodic:
        buf.put(r, PERIODIC_LANE)
    run_idle(t)
    wh = ld.wh
    assert sorted(wh.state["cache"]) == sorted(r.source_record_id for r in online)
    assert sorted(wh.state["facts"]) == sorted(r.source_record_id for r in periodic)   # no Live fact before flush
    assert t.cache_pending == 12 and t.stats["cache_flushed"] == 0                     # peak: no flush
    snap = t.snapshot()
    assert snap["cache_pending"] == 12 and snap["facts_in_dw"] == 8 and snap["live_cache"] is True


def test_requirement_a_flush_continues_with_no_input_until_cache_empty():
    wh, ld = cache_loader()
    ld.load([make(sid=i) for i in range(1, 1201)], target="cache")         # left over from an earlier run
    control, buf, t, _ = make_thread(mode="non-peak", loader=ld)
    assert t.cache_pending == 1200 and len(buf) == 0 and not t.mesh.queue   # nothing arriving at all
    assert t.iteration() and t.cache_pending == 700
    assert t.iteration() and t.cache_pending == 200
    assert t.iteration() and t.cache_pending == 0
    assert t.iteration() is False                                            # empty -> idle
    assert len(wh.state["facts"]) == 1200 and wh.state["cache"] == {}
    assert t.stats["cache_flush_batches"] == 3


def test_requirement_a_real_thread_drains_cache_after_input_finished():
    wh, ld = cache_loader()
    ld.load([make(sid=i) for i in range(1, 1301)], target="cache")
    control, buf, t, _ = make_thread(mode="non-peak", loader=ld)
    t.idle_wait = 0.01
    t.start()
    end = time.time() + 10
    while time.time() < end and t.snapshot().get("cache_pending", 1) != 0:
        time.sleep(0.02)
    t.request_drain()
    t.join(5)
    assert wh.state["cache"] == {} and len(wh.state["facts"]) == 1300 and not t.is_alive()


def test_no_flush_in_peak_or_while_draining_and_rows_survive_quit():
    wh, ld = cache_loader()
    ld.load([make(sid=i) for i in range(1, 4)], target="cache")
    control, buf, t, _ = make_thread(mode="peak", loader=ld)
    assert t.iteration() is False and len(wh.state["cache"]) == 3
    control.handle_command("non-peak")
    t.request_drain()
    assert t.iteration() is False and len(wh.state["cache"]) == 3          # quit never flushes or deletes


def test_flush_retried_then_error_keeps_rows_cached():
    wh, ld = cache_loader()
    ld.load([make(sid=1)], target="cache")
    control, buf, t, _ = make_thread(mode="non-peak", loader=ld)
    t.load_attempts = 2
    wh.fail_flush = "after_copy"
    with pytest.raises(dl.LoadError):
        t.iteration()
    assert list(wh.state["cache"]) == ["ON-1"] and wh.state["facts"] == {}
    assert t.stats["load_retries"] == 1


def test_cache_off_keeps_the_original_single_call():
    calls = []

    class Recorder(f7.FakeLoader):
        def load(self, records):                                            # no target parameter at all
            calls.append([r.source_record_id for r in records])
            return super().load(records)
    loader = Recorder()
    control, buf, t, _ = make_thread(live_cache=False, loader=loader)
    for r in f7.online_records(3) + f7.periodic_records(2):
        buf.put(r, ONLINE_LANE if r.sales_mode == cfg.ONLINE else PERIODIC_LANE)
    run_idle(t)
    assert len(loader.loaded) == 5
    assert len(calls) == 1 and sorted(calls[0]) == ["ON-1", "ON-2", "ON-3", "PE-1", "PE-2"]   # one mixed batch, as before
    assert t.snapshot()["live_cache"] is False and t.snapshot()["facts_in_dw"] is None


# ------------------------------------------------------------------ completion, status, restart, options
def test_run_not_completed_while_cache_has_rows(tmp_path):
    wh, ld = cache_loader()
    ld.load([make(sid=i) for i in range(1, 4)], target="cache")
    control = RunControl(speed_mode="peak", hour_seconds=0.05)
    buf, join = f7.make_join(50, 10)
    staging = f7.FakeStaging({})
    store = f7.FakeShedStore(f7.FakeLoader(), staging)
    p = Pipeline(control, buf, join, ld, store, staging, f7.write_online_csv(tmp_path / "o.csv", 0),
                 idle_wait=0.01, retry_wait=0, live_cache=True)
    p.start()
    assert p.online_thread.done.wait(5) and p.periodic_thread.done.wait(5)
    time.sleep(0.2)
    assert not p.all_data_loaded()                                          # 3 Live rows still cached
    assert "Live rows waiting in Live_Cache: 3" in control.status_text()
    control.handle_command("non-peak")
    end = time.time() + 10
    while time.time() < end and not p.all_data_loaded():
        time.sleep(0.02)
    assert p.all_data_loaded() and wh.state["cache"] == {}
    p.shutdown(timeout=10)


def test_status_distinguishes_the_four_kinds_of_waiting_data():
    c = RunControl()
    c.status_provider = lambda: {"buffer": {}, "records_in_h": 0, "shed_pending": 11, "live_cache": True,
                                 "cache_pending": 22, "facts_in_dw": 33, "periodic_waiting_on_disk": 44}
    s = c.status_text()
    for text in ("facts in Fact_Sales: 33", "Live rows waiting in Live_Cache: 22",
                 "periodic rows not yet released (waiting on disk): 44", "still on shed disk: 11"):
        assert text in s


def test_live_cache_option_is_off_by_default():
    assert parse_run_options([]).live_cache is False
    assert parse_run_options(["--live-cache"]).live_cache is True


class _Cur:
    def __init__(self, log, result=None):
        self.log, self.rowcount, self.result = log, 0, result or []

    def execute(self, sql, params=()):
        self.log.append((" ".join(sql.split()), params))

    def fetchall(self):
        return self.result

    def close(self):
        pass


class _Conn:
    def __init__(self, ids=(), fail_delete=False):
        self.log, self.ids, self.fail_delete = [], list(ids), fail_delete

    def cursor(self):
        conn = self

        class C(_Cur):
            def execute(self, sql, params=()):
                super().execute(sql, params)
                if sql.startswith("SELECT cache_id"):
                    self.result = [(i,) for i in conn.ids]
                elif sql.startswith("INSERT INTO Fact_Sales"):
                    self.rowcount = len(conn.ids)
                elif sql.startswith("DELETE FROM Live_Cache"):
                    if conn.fail_delete:
                        raise RuntimeError("lost connection")
                    self.rowcount = len(conn.ids)
        return C(self.log)

    def commit(self):
        self.log.append(("COMMIT", ()))

    def rollback(self):
        self.log.append(("ROLLBACK", ()))


def test_mysql_flush_is_one_parameterized_transaction():
    conn = _Conn(ids=[5, 6])
    assert dl.MySQLWarehouse(conn, include_cache=True).flush_live_cache(500) == (2, 2, 2)
    sqls = [s for s, _ in conn.log]
    assert sqls[1].startswith("SELECT cache_id FROM Live_Cache ORDER BY cache_id LIMIT %s FOR UPDATE")
    assert "INSERT INTO Fact_Sales" in sqls[2] and "NOT EXISTS (SELECT 1 FROM Fact_Sales f WHERE f.source_record_id = c.source_record_id)" in sqls[2]
    assert sqls[3] == "DELETE FROM Live_Cache WHERE cache_id IN (%s, %s)" and sqls[4] == "COMMIT"
    assert conn.log[2][1] == [5, 6] and conn.log[3][1] == [5, 6]
    bad = _Conn(ids=[5], fail_delete=True)
    with pytest.raises(RuntimeError):
        dl.MySQLWarehouse(bad, include_cache=True).flush_live_cache(500)
    assert bad.log[-1] == ("ROLLBACK", ()) and ("COMMIT", ()) not in bad.log


def test_mysql_duplicate_check_reads_cache_only_when_enabled():
    for include, expected in ((False, ["Fact_Sales"]), (True, ["Fact_Sales", "Live_Cache"])):
        conn = _Conn()
        dl.MySQLWarehouse(conn, include_cache=include).existing_facts(["ON-1"])
        tables = [s.split(" FROM ")[1].split()[0] for s, _ in conn.log if s.startswith("SELECT source_record_id")]
        assert tables == expected


def test_restart_skips_online_lines_waiting_in_cache():
    for include, expected in ((False, 1), (True, 2)):
        conn = _Conn()
        ls.MySQLShedStore(conn, include_cache=include).loaded_online_ids()
        assert sum(1 for s, _ in conn.log if s.startswith("SELECT source_record_id")) == expected
    assert any("FROM Live_Cache WHERE source_record_id LIKE 'ON-%'" in s for s, _ in conn.log)


# ------------------------------------------------------------------ main: build_runtime and ensure_live_cache
def test_main_live_cache_wiring_and_safe_table_creation(monkeypatch):
    import importlib.util
    spec = importlib.util.spec_from_file_location("mesh_main_bonus", os.path.join(os.path.dirname(__file__), "..", "Mesh-Join", "main.py"))
    M = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(M)
    stmts = M.live_cache_statements()
    assert stmts[0].startswith("CREATE TABLE Live_Cache") and stmts[1].startswith("CREATE INDEX ix_cache_transaction")

    seen = {}
    monkeypatch.setattr(M, "MySQLPartitionReader", lambda conn, t, c: type("R", (), {"partition_count": 1})())
    monkeypatch.setattr(M, "MySQLWarehouse", lambda conn, **kw: seen.setdefault("wh", kw) and None)
    monkeypatch.setattr(M, "DWLoader", lambda wh: "loader")
    monkeypatch.setattr(M, "MySQLShedStore", lambda conn, **kw: seen.setdefault("shed", kw) and None)
    monkeypatch.setattr(M, "MySQLStagingSource", lambda conn: None)
    monkeypatch.setattr(M, "Pipeline", lambda *a, **kw: seen.setdefault("pipeline", kw) and "p")
    conn = type("C", (), {"close": lambda self: None})
    M.build_runtime({"database": "x_test"}, RunControl(), "o.csv", lambda s: conn(), live_cache=True)
    assert seen == {"wh": {"include_cache": True}, "shed": {"include_cache": True}, "pipeline": {"live_cache": True}}

    class DB:
        def __init__(self, present):
            self.present, self.executed, self.committed = present, [], False

        def cursor(self):
            db_ = self

            class C:
                def execute(self, sql, params=()):
                    db_.executed.append(sql)
                    self.r = [(db_.present,)] if "information_schema" in sql else [("retail_dw_bonus_test",)]

                def fetchall(self):
                    return self.r

                def close(self):
                    pass
            return C()

        def commit(self):
            self.committed = True

        def close(self):
            pass
    s = {"database": "retail_dw_bonus_test"}
    d = DB(1)
    assert M.ensure_live_cache(s, lambda _: d, confirm=lambda p: "", out=lambda *_: None) == "present" and d.executed[-1].startswith("SELECT")
    d = DB(0)
    with pytest.raises(M.PreparationError):
        M.ensure_live_cache(s, lambda _: d, confirm=lambda p: "YES", out=lambda *_: None)   # must type the name
    assert not any(x.startswith("CREATE") for x in d.executed) and not d.committed
    d = DB(0)
    assert M.ensure_live_cache(s, lambda _: d, confirm=lambda p: "retail_dw_bonus_test", out=lambda *_: None) == "created"
    assert [x.split("(")[0].strip() for x in d.executed if x.startswith("CREATE")] == [
        "CREATE TABLE Live_Cache", "CREATE INDEX ix_cache_transaction ON Live_Cache"] and d.committed
