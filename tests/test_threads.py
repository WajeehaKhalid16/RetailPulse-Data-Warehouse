"""Phase 7 thread tests: commands, OnlineThread, PeriodicThread, Pipeline (fake clock / fake storage, no MySQL)."""
import os
import sys
import threading
import time

import pytest

sys.path.insert(0, os.path.dirname(__file__))
from phase7_fakes import (FakeClock, FakeLoader, FakeShedStore, FakeStaging, make_join,  # noqa: E402
                          online_records, staging_rows, write_online_csv)
import config as cfg  # noqa: E402
from online_thread import OnlineThread  # noqa: E402
from periodic_thread import PeriodicThread, next_tick_after  # noqa: E402
from pipeline import Pipeline  # noqa: E402
from run_control import RealClock, RunControl, parse_run_options  # noqa: E402
from stream_buffer import ONLINE_LANE, StreamBuffer  # noqa: E402


# ------------------------------------------------------------------ commands and options
def test_seven_commands_and_status():
    c = RunControl()
    c.status_provider = lambda: {"buffer": {"total": 12, "capacity": 1000, "online": 7, "periodic": 5, "recovered": 0},
                                 "records_in_h": 900, "shed_pending": 4321}
    assert c.handle_command("online")[0].startswith("form mode = online") and c.form == "online"
    assert not c.periodic_allowed() and c.online_allowed()
    c.handle_command("periodic")
    assert c.form == "periodic" and not c.online_allowed() and c.periodic_allowed()
    c.handle_command("both")
    assert c.form == "both" and c.online_allowed() and c.periodic_allowed()
    msg, _ = c.handle_command("non-peak")
    assert c.speed_mode == "non-peak" and c.current_speed() == 10 and "shed" in msg
    assert not c.shedding_allowed() and c.recovery_allowed()
    c.handle_command("peak")
    assert c.current_speed() == 80 and c.shedding_allowed() and not c.recovery_allowed()
    status, quit_ = c.handle_command("status")
    assert not quit_
    for text in ("form=both, arrival=peak", "80 transactions/second", "12 / 1,000", "transactions in H: 900",
                 "still on shed disk: 4,321"):
        assert text in status
    assert c.handle_command("quit")[1] is True
    assert c.handle_command("  PEAK ")[0].startswith("arrival mode = peak")


def test_speed_command_and_invalid_input():
    c = RunControl()
    assert c.handle_command("speed peak 120")[0] == "peak speed = 120 transactions/second"
    assert c.current_speed() == 120
    c.handle_command("speed non-peak 5")
    c.handle_command("non-peak")
    assert c.current_speed() == 5
    for bad in ("speed peak -3", "speed peak abc", "speed fast 10", "hello", "online now"):
        msg, quit_ = c.handle_command(bad)
        assert not quit_ and c.current_speed() == 5 and c.form == "both"
    assert "commands:" in c.handle_command("hello")[0]


def test_command_line_options_and_startup_text():
    a = parse_run_options([])
    assert (a.peak, a.non_peak, a.hour_seconds, a.mode) == (80, 10, 60, "peak")
    b = parse_run_options(["--peak", "100", "--non-peak", "20", "--hour-seconds", "30", "--mode", "non-peak"])
    assert (b.peak, b.non_peak, b.hour_seconds, b.mode) == (100, 20, 30, "non-peak")
    with pytest.raises(SystemExit):
        parse_run_options(["--peak", "0"])
    text = RunControl().startup_text()
    for part in ("Stream arrival mode : peak", "Peak speed          : 80", "Non-peak speed      : 10",
                 "One simulated hour  : 60 seconds", "Stream buffer limit : 1,000"):
        assert part in text


# ------------------------------------------------------------------ OnlineThread
class TimedBuffer(StreamBuffer):
    """Records the (fake) time of each put; can run a hook after the n-th record."""

    def __init__(self, clock, capacity=100000, hook_at=None, hook=None):
        super().__init__(capacity)
        self.clock, self.times, self.hook_at, self.hook = clock, [], hook_at, hook

    def put_wait(self, record, lane, timeout=None):
        ok = super().put_wait(record, lane, timeout)
        if ok:
            self.times.append(self.clock.now())
            if self.hook_at and len(self.times) == self.hook_at:
                self.hook()
        return ok


def run_online(tmp_path, n, control, buffer, clock, already=None):
    t = OnlineThread(control, buffer, write_online_csv(tmp_path / "online.csv", n), already_loaded=already, clock=clock)
    t.start()
    t.done.wait(10)
    return t


def test_online_thread_ids_order_and_peak_speed(tmp_path):
    clock = FakeClock()
    control = RunControl()
    buf = TimedBuffer(clock)
    t = run_online(tmp_path, 160, control, buf, clock)
    assert t.error is None and t.end_of_file and t.sent == 160
    recs = buf.take(1000)
    assert [r.source_record_id for r in recs] == [f"ON-{i}" for i in range(1, 161)]
    assert recs[0].transaction_id == "T1" and recs[0].sales_mode == "Online" and recs[0].processing_mode == "NEAR_REAL_TIME"
    gaps = [b - a for a, b in zip(buf.times, buf.times[1:])]
    assert all(abs(g - 1 / 80) < 1e-9 for g in gaps)                       # 80 transactions per second
    assert abs(buf.times[-1] - buf.times[0] - 159 / 80) < 1e-6


def test_online_speed_change_applies_immediately(tmp_path):
    clock = FakeClock()
    control = RunControl()
    buf = TimedBuffer(clock, hook_at=40, hook=lambda: control.handle_command("non-peak"))
    run_online(tmp_path, 60, control, buf, clock)
    gaps = [b - a for a, b in zip(buf.times, buf.times[1:])]
    assert all(abs(g - 1 / 80) < 1e-9 for g in gaps[:39])
    assert all(abs(g - 1 / 10) < 1e-9 for g in gaps[40:])                   # 10 per second after the switch


def test_online_restart_skips_loaded_lines_without_pacing(tmp_path):
    clock = FakeClock()
    control = RunControl()
    buf = TimedBuffer(clock)
    t = run_online(tmp_path, 10, control, buf, clock, already={"ON-1", "ON-2", "ON-3", "ON-7"})
    assert [r.source_record_id for r in buf.take(100)] == ["ON-4", "ON-5", "ON-6", "ON-8", "ON-9", "ON-10"]
    assert t.skipped_loaded == 4 and t.sent == 6


def test_online_paused_in_periodic_mode(tmp_path):
    control = RunControl(form="periodic")
    buf = StreamBuffer(100)
    t = OnlineThread(control, buf, write_online_csv(tmp_path / "o.csv", 5), clock=FakeClock())
    t.start()
    time.sleep(0.3)
    assert len(buf) == 0 and t.sent == 0                                    # reader paused, place kept
    control.handle_command("both")
    t.done.wait(5)
    assert [r.source_record_id for r in buf.take(10)] == [f"ON-{i}" for i in range(1, 6)]


def test_online_waits_when_buffer_full_never_sheds(tmp_path):
    control = RunControl(peak_speed=100000)
    buf = StreamBuffer(5)
    t = OnlineThread(control, buf, write_online_csv(tmp_path / "o.csv", 12), clock=RealClock())
    t.start()
    time.sleep(0.3)
    assert len(buf) == 5 and t.sent == 5 and t.is_alive()                  # waiting, nothing dropped
    got = []
    while len(got) < 12:
        got += buf.take(5)
        time.sleep(0.05)
    t.done.wait(5)
    assert [r.source_record_id for r in got] == [f"ON-{i}" for i in range(1, 13)]


def test_online_bad_header_stops_safely(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("a,b\n1,2\n", encoding="utf-8")
    control = RunControl()
    t = OnlineThread(control, StreamBuffer(10), path, clock=FakeClock())
    t.start()
    t.done.wait(5)
    assert t.error and "header" in t.error and control.stop_producers.is_set()


def test_online_stops_on_quit(tmp_path):
    control = RunControl(peak_speed=5)
    buf = StreamBuffer(100)
    t = OnlineThread(control, buf, write_online_csv(tmp_path / "o.csv", 1000), clock=RealClock())
    t.start()
    time.sleep(0.3)
    control.request_stop()
    assert t.done.wait(2) and not t.end_of_file and t.sent < 1000


# ------------------------------------------------------------------ PeriodicThread
def test_group_0_first_then_one_per_tick_exactly_once():
    staging = FakeStaging(staging_rows([4, 5, 3]))
    got = []
    t = PeriodicThread(RunControl(), staging, got.append, clock=FakeClock())
    assert [t.tick(), t.tick(), t.tick(), t.tick()] == [0, 1, 2, None]
    assert t.all_released and [len(g) for g in got] == [4, 5, 3]
    assert [r.source_record_id for r in got[0]] == ["PE-1", "PE-2", "PE-3", "PE-4"]
    assert all(r.sales_mode == "Periodic" and r.processing_mode == "PERIODIC" for g in got for r in g)


def test_online_only_mode_releases_nothing_and_no_burst_afterwards():
    staging = FakeStaging(staging_rows([2, 2, 2, 2]))
    control = RunControl()
    got = []
    t = PeriodicThread(control, staging, got.append, clock=FakeClock())
    t.tick()                                                                # group 0
    control.handle_command("online")
    assert t.tick() is None and t.tick() is None and t.skipped_ticks == 2   # two hours: nothing extracted
    control.handle_command("both")
    assert t.tick() == 1 and len(got) == 2                                  # next tick: ONE group only
    assert next_tick_after(0, 250, 60) == 300                               # missed ticks skipped, no catch-up
    assert next_tick_after(0, 59.9, 60) == 60 and next_tick_after(60, 60, 60) == 120


def test_periodic_schedule_on_fake_clock():
    staging = FakeStaging(staging_rows([3, 3, 3]))
    control = RunControl(hour_seconds=60)
    t = PeriodicThread(control, staging, lambda recs: None, clock=FakeClock())
    t.start()
    assert t.done.wait(5)
    assert [(round(when), group) for when, group, _ in t.release_log] == [(0, 0), (60, 1), (120, 2)]
    assert t.all_released and t.error is None


def test_periodic_thread_stops_on_quit():
    staging = FakeStaging(staging_rows([1, 1, 1]))
    control = RunControl(hour_seconds=3600)
    t = PeriodicThread(control, staging, lambda recs: None, clock=RealClock())
    t.start()
    time.sleep(0.2)
    control.request_stop()
    assert t.done.wait(2) and t.groups_released == 1                        # only group 0 went out


# ------------------------------------------------------------------ Pipeline: whole run, quit, restart
def build_pipeline(tmp_path, n_online, group_sizes, capacity=50, chunk=20, hour=0.25, speed=4000, mode="peak",
                   loader=None, staging=None, store=None):
    control = RunControl(peak_speed=speed, non_peak_speed=speed, hour_seconds=hour, speed_mode=mode)
    buf, join = make_join(capacity, chunk)
    loader = loader or FakeLoader()
    staging = staging or FakeStaging(staging_rows(group_sizes))
    store = store or FakeShedStore(loader, staging)
    p = Pipeline(control, buf, join, loader, store, staging, write_online_csv(tmp_path / "online.csv", n_online),
                 idle_wait=0.01, retry_wait=0)
    return control, p, loader, staging, store


def wait_for(cond, timeout=20):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.02)
    return False


def test_full_run_peak_sheds_then_non_peak_recovers_everything(tmp_path):
    control, p, loader, staging, store = build_pipeline(tmp_path, 300, [120, 120, 120])
    p.start()
    assert wait_for(lambda: p.periodic_thread.all_released and p.online_thread.end_of_file)
    assert wait_for(lambda: p.meshjoin_thread.drained())
    shed = len(store.rows)
    assert shed > 0                                                          # groups bigger than the buffer: shed in peak
    control.handle_command("non-peak")
    assert wait_for(p.all_data_loaded)
    final = p.shutdown(timeout=10)
    expected = {f"ON-{i}" for i in range(1, 301)} | {f"PE-{i}" for i in range(1, 361)}
    assert set(loader.loaded) == expected and len(loader.order) == len(expected)   # each exactly once
    assert store.totals() == {"shed_peak": shed, "shed_non_peak": 0, "recovered": shed}
    assert final["shed_pending"] == 0 and final["error"] is None
    assert not any(t.is_alive() for t in (p.online_thread, p.periodic_thread, p.meshjoin_thread))


def test_quit_drains_accepted_records_and_keeps_shed_rows(tmp_path):
    control, p, loader, staging, store = build_pipeline(tmp_path, 5000, [150] * 6, hour=0.3, speed=500)
    p.start()
    assert wait_for(lambda: p.periodic_thread.groups_released >= 2)
    final = p.shutdown(timeout=10)
    assert not any(t.is_alive() for t in (p.online_thread, p.periodic_thread, p.meshjoin_thread))
    sent_online = {f"ON-{i}" for i in range(1, p.online_thread.sent + 1)}
    released = {f"PE-{r['staging_id']}" for r in staging.released_rows()}
    shed_pending = {row["record"].source_record_id for row in store.rows if row["recovered"] == 0}
    loaded = set(loader.loaded)
    assert sent_online <= loaded                                             # every accepted online record loaded
    assert released == (loaded & released) | shed_pending                    # released = loaded + still on shed disk
    assert not (loaded & shed_pending)
    assert len(loader.order) == len(loaded)                                  # no duplicates
    assert final["records_in_h"] == 0 and final["buffer"]["total"] == 0
    assert len(staging.released) < 6                                         # later groups never extracted
    assert final["shed_pending"] == len(shed_pending)


def test_restart_is_idempotent(tmp_path):
    groups = staging_rows([6, 6, 6])
    staging = FakeStaging(groups)
    staging.released = {0, 1}                                                # groups 0 and 1 were released before
    loader = FakeLoader()
    for r in online_records(3):                                              # ON-1..ON-3 already in Fact_Sales
        r.customer = {}
        r.product = {}
        r.customer_matches = r.product_matches = 1
        loader.loaded[r.source_record_id] = r
        loader.order.append(r.source_record_id)
    from phase7_fakes import periodic_records
    loaded_pe = periodic_records(2, first_id=1)                              # PE-1, PE-2 loaded
    shed_rows = periodic_records(3, first_id=7)                              # PE-7..PE-9 on the shed disk
    store = FakeShedStore(loader, staging)
    store.shed(shed_rows, "peak")
    store.shed(periodic_records(1, first_id=2)[:0], "peak")
    for r in loaded_pe:
        loader.loaded[r.source_record_id] = r
        loader.order.append(r.source_record_id)
    store.rows[0]["recovered"] = 1                                           # PE-7 flagged recovered but no fact
    loader.loaded["PE-8"] = shed_rows[1]                                     # PE-8 loaded but flag still 0
    loader.order.append("PE-8")
    control, p, loader, staging, store = build_pipeline(tmp_path, 8, [6, 6, 6], mode="non-peak",
                                                        loader=loader, staging=staging, store=store)
    r = p.restart
    assert r["shed_marked_recovered"] == 1 and r["shed_reset_to_pending"] == 1
    assert [row["staging_id"] for row in r["orphan_periodic_rows"]] == [3, 4, 5, 6, 10, 11, 12]
    assert r["loaded_online_ids"] == {"ON-1", "ON-2", "ON-3"}
    p.start()
    assert wait_for(p.all_data_loaded)
    p.shutdown(timeout=10)
    assert set(loader.loaded) == {f"ON-{i}" for i in range(1, 9)} | {f"PE-{i}" for i in range(1, 19)}
    assert len(loader.order) == len(set(loader.order))                       # nothing loaded twice
    assert p.online_thread.skipped_loaded == 3
    assert all(row["recovered"] == 1 for row in store.rows)
