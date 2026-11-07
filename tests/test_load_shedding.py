"""Load shedding and recovery tests (fake storage, no MySQL). MeshJoinThread is driven one iteration at a time."""
import os
import sys
from datetime import datetime
from decimal import Decimal

import pytest

sys.path.insert(0, os.path.dirname(__file__))
from phase7_fakes import FakeClock, FakeLoader, FakeShedStore, make_join, online_records, periodic_records  # noqa: E402
import config as cfg  # noqa: E402
import load_shedding as ls  # noqa: E402
from meshjoin_thread import MeshJoinThread  # noqa: E402
from run_control import RunControl  # noqa: E402
from stream_buffer import ONLINE_LANE, PERIODIC_LANE, RECOVERED_LANE  # noqa: E402


def make_thread(capacity=10, chunk=4, mode="peak", form="both", loader=None, store=None):
    control = RunControl(speed_mode=mode, form=form)
    buf, join = make_join(capacity, chunk)
    loader = loader or FakeLoader()
    store = store or FakeShedStore(loader)
    t = MeshJoinThread(control, buf, join, loader, store, clock=FakeClock(), retry_wait=0)
    return control, buf, join, loader, store, t


def run_until_idle(t, limit=500):
    for _ in range(limit):
        if not t.iteration():
            return
    raise AssertionError("did not become idle")


# ------------------------------------------------------------------ rules
def test_shed_only_in_peak_when_full_and_not_draining():
    assert ls.should_shed("peak", True) is True
    assert ls.should_shed("peak", False) is False
    assert ls.should_shed("non-peak", True) is False
    assert ls.should_shed("peak", True, draining=True) is False


def test_recover_rules():
    assert ls.may_recover(True, periodic_waiting=False) is True
    assert ls.may_recover(False, periodic_waiting=False) is False
    assert ls.may_recover(True, periodic_waiting=True) is False
    assert ls.may_recover(True, periodic_waiting=False, draining=True) is False
    c = RunControl(speed_mode="non-peak", form="online")
    assert c.recovery_allowed() is False                          # D7: paused in online-only mode
    assert RunControl(speed_mode="non-peak", form="periodic").recovery_allowed() is True
    assert RunControl(speed_mode="peak", form="both").recovery_allowed() is False


def test_online_records_can_never_be_shed():
    with pytest.raises(ValueError):
        ls.check_sheddable(online_records(1)[0])
    with pytest.raises(ValueError):
        FakeShedStore().shed(online_records(2), "peak")
    ls.check_sheddable(periodic_records(1)[0])


def test_record_from_shed_row_keeps_modes():
    r = ls.record_from_shed_row({"source_record_id": bytearray(b"PE-9"), "transaction_id": "536370",
                                 "customer_id": "12583", "product_id": bytearray(b"85123A"), "quantity": 6,
                                 "unit_price": Decimal("2.550"), "event_time": datetime(2010, 12, 1, 8, 45),
                                 "sales_mode": "Periodic", "processing_mode": "PERIODIC"})
    assert (r.source_record_id, r.product_id, r.sales_mode, r.processing_mode) == ("PE-9", "85123A", "Periodic", "PERIODIC")
    assert r.unit_price == Decimal("2.550")


# ------------------------------------------------------------------ shedding (peak)
def test_peak_overflow_is_persisted_then_dropped():
    control, buf, join, loader, store, t = make_thread(capacity=10, chunk=4)
    for r in online_records(3):
        buf.put(r, ONLINE_LANE)
    group = periodic_records(25)
    t.submit_periodic(group)
    t._admit_periodic()
    assert buf.counts()["periodic"] == 7 and buf.free_space() == 0          # filled to the full 1-of-10 capacity
    shed = [row["record"] for row in store.rows]
    assert [r.source_record_id for r in shed] == [r.source_record_id for r in group[7:]]
    assert all(row["shed_mode"] == "peak" and row["recovered"] == 0 for row in store.rows)
    assert not t.periodic_waiting() and t.stats["shed_peak"] == 18 and t.shed_pending == 18


def test_shed_failure_keeps_records_in_memory():
    control, buf, join, loader, store, t = make_thread(capacity=10)
    store.fail_shed = True
    t.submit_periodic(periodic_records(25))
    with pytest.raises(RuntimeError):
        t._admit_periodic()
    assert t.periodic_waiting() and len(t._pending) == 15                   # not dropped
    assert store.rows == []


def test_full_capacity_used_no_reserve():
    control, buf, join, loader, store, t = make_thread(capacity=1000, chunk=500)
    t.submit_periodic(periodic_records(2500))
    t._admit_periodic()
    assert buf.counts()["periodic"] == 1000 and len(store.rows) == 1500     # D2: all 1,000 slots usable


def test_non_peak_never_sheds_and_admits_over_iterations():
    control, buf, join, loader, store, t = make_thread(capacity=10, chunk=4, mode="non-peak")
    group = periodic_records(25)
    t.submit_periodic(group)
    run_until_idle(t)
    assert store.rows == [] and sorted(loader.loaded) == sorted(r.source_record_id for r in group)


def test_only_one_group_held_at_a_time():
    control, buf, join, loader, store, t = make_thread(capacity=10, mode="non-peak")
    t.submit_periodic(periodic_records(25))
    import threading
    second = threading.Thread(target=t.submit_periodic, args=(periodic_records(5, first_id=100),))
    second.start()
    second.join(0.3)
    assert second.is_alive()                                                 # waits: slot still busy
    run_until_idle(t)
    second.join(2)
    assert not second.is_alive()
    run_until_idle(t)
    assert len(loader.loaded) == 30


# ------------------------------------------------------------------ priority
def test_priority_online_then_periodic_then_recovered():
    control, buf, join, loader, store, t = make_thread(capacity=20, chunk=4, mode="non-peak")
    for r in periodic_records(3):
        buf.put(r, PERIODIC_LANE)
    for r in periodic_records(2, first_id=50):
        buf.put(r, RECOVERED_LANE)
    for r in online_records(2):
        buf.put(r, ONLINE_LANE)
    join.step()
    first_chunk = [r.source_record_id for r in join.queue[0].records]
    assert first_chunk == ["ON-1", "ON-2", "PE-1", "PE-2"]
    join.step()
    assert [r.source_record_id for r in join.queue[1].records] == ["PE-3", "PE-50", "PE-51"]


def test_recovery_waits_until_submitted_group_is_admitted():
    control, buf, join, loader, store, t = make_thread(capacity=10, mode="non-peak")
    store.shed(periodic_records(5, first_id=500), "peak")
    t.submit_periodic(periodic_records(25))
    t.iteration()
    assert buf.counts()["recovered"] == 0 and t.stats["recovered_admitted"] == 0


# ------------------------------------------------------------------ recovery (non-peak)
def test_recovery_oldest_first_marked_only_after_load():
    loader = FakeLoader()
    store = FakeShedStore(loader)
    shed = periodic_records(12)
    store.shed(shed, "peak")
    control, buf, join, loader, store, t = make_thread(capacity=10, chunk=4, mode="non-peak", loader=loader, store=store)
    t.iteration()
    assert t.stats["recovered_admitted"] == 4 and buf.counts()["recovered"] == 4   # min(free 10, chunk 4)
    assert sorted(t._recovering) == ["PE-1", "PE-2", "PE-3", "PE-4"]
    assert store.pending_count() == 12                                      # nothing marked before loading
    run_until_idle(t)
    assert store.pending_count() == 0 and t.shed_pending == 0
    assert [loader.loaded[i].processing_mode for i in loader.loaded] == ["PERIODIC"] * 12
    assert all(loader.loaded[i].sales_mode == "Periodic" for i in loader.loaded)
    assert loader.order[:4] == ["PE-1", "PE-2", "PE-3", "PE-4"]             # oldest first
    assert t.stats["recovered_loaded"] == 12


def test_recovered_not_marked_when_loading_fails():
    loader = FakeLoader(fail_times=5)
    store = FakeShedStore(loader)
    store.shed(periodic_records(4), "peak")
    control, buf, join, loader, store, t = make_thread(capacity=10, chunk=4, mode="non-peak", loader=loader, store=store)
    t.load_attempts = 2
    with pytest.raises(Exception):
        run_until_idle(t)
    assert store.pending_count() == 4 and loader.loaded == {}               # still pending on the shed disk


def test_no_recovery_in_peak_or_online_mode_or_while_draining():
    for mode, form, drain in (("peak", "both", False), ("non-peak", "online", False), ("non-peak", "both", True)):
        loader = FakeLoader()
        store = FakeShedStore(loader)
        store.shed(periodic_records(3), "peak")
        control, buf, join, loader, store, t = make_thread(mode=mode, form=form, loader=loader, store=store)
        if drain:
            t.request_drain()
        t.iteration()
        assert len(buf) == 0 and t.stats["recovered_admitted"] == 0, (mode, form, drain)


# ------------------------------------------------------------------ peak -> non-peak, no loss, no duplicates
def test_peak_then_non_peak_every_record_loaded_exactly_once():
    control, buf, join, loader, store, t = make_thread(capacity=10, chunk=4)
    online = online_records(30)
    groups = [periodic_records(25, first_id=1), periodic_records(25, first_id=101)]
    for r in online[:10]:
        buf.put(r, ONLINE_LANE)
    t.submit_periodic(groups[0])
    t.iteration()
    for r in online[10:]:
        while not buf.put(r, ONLINE_LANE):
            t.iteration()
    t.submit_periodic(groups[1])
    run_until_idle(t)
    shed_in_peak = len(store.rows)
    assert shed_in_peak > 0 and store.pending_count() == shed_in_peak
    control.handle_command("non-peak")
    run_until_idle(t)
    expected = [r.source_record_id for r in online + groups[0] + groups[1]]
    assert sorted(loader.loaded) == sorted(expected) and len(loader.order) == len(expected)
    assert store.pending_count() == 0 and all(row["recovered"] == 1 for row in store.rows)
    assert store.totals() == {"shed_peak": shed_in_peak, "shed_non_peak": 0, "recovered": shed_in_peak}
    assert all(loader.loaded[i].processing_mode == ("NEAR_REAL_TIME" if i.startswith("ON-") else "PERIODIC")
               for i in loader.loaded)


def test_drain_admits_rest_of_group_without_shedding():
    control, buf, join, loader, store, t = make_thread(capacity=10, chunk=4)
    t.submit_periodic(periodic_records(25))
    t.request_drain()
    run_until_idle(t)
    assert store.rows == [] and len(loader.loaded) == 25 and t.drained()


# ------------------------------------------------------------------ MySQL store: parameters only
class RecCursor:
    def __init__(self, log):
        self.log, self.rowcount = log, 0

    def execute(self, sql, params=()):
        self.log.append((sql, params))
        self.result = [(0,)] if "COUNT(*)" in sql else []

    def executemany(self, sql, rows):
        self.log.append((sql, list(rows)))

    def fetchall(self):
        return self.result

    def close(self):
        pass


class RecConn:
    def __init__(self):
        self.log = []

    def cursor(self):
        return RecCursor(self.log)

    def commit(self):
        self.log.append(("COMMIT", ()))

    def rollback(self):
        pass


def test_mysql_shed_store_sql():
    conn = RecConn()
    store = ls.MySQLShedStore(conn)
    with pytest.raises(ValueError):
        store.shed(online_records(1), "peak")
    assert conn.log == []                                                   # refused before any SQL
    store.shed(periodic_records(2), "peak")
    sql, rows = conn.log[0]
    assert sql.startswith("INSERT INTO shed_table (source_record_id") and "NOW(3), %s, 0)" in sql
    assert rows[0][0] == "PE-1" and rows[0][-1] == "peak" and rows[0][-2] == "PERIODIC"
    assert conn.log[1] == ("COMMIT", ())
    store.fetch_unrecovered(7, 500)
    assert "WHERE recovered = 0 AND shed_id > %s ORDER BY shed_id LIMIT %s" in conn.log[-1][0]
    assert conn.log[-1][1] == (7, 500)
    store.mark_recovered(["PE-1", "PE-2"])
    assert "WHERE recovered = 0 AND source_record_id IN (%s, %s)" in conn.log[-2][0]
    for sql, _ in conn.log:
        assert "PE-1" not in sql
