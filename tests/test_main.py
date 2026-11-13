"""Phase 8 tests for Mesh-Join/main.py (no MySQL: database calls and threads use fakes)."""
import importlib.util
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta

import pandas as pd
import pytest

TESTS = os.path.dirname(__file__)
PROJECT = os.path.dirname(TESTS)
sys.path.insert(0, TESTS)
sys.path.insert(0, os.path.join(PROJECT, "Mesh-Join"))
import phase7_fakes as f7  # noqa: E402

spec = importlib.util.spec_from_file_location("mesh_main", os.path.join(PROJECT, "Mesh-Join", "main.py"))
M = importlib.util.module_from_spec(spec)
spec.loader.exec_module(M)

SECRET = "pw-Never-Print-123"


# ------------------------------------------------------------------ helpers
def synthetic_clean_df(invoices=400):
    rows, t0 = [], datetime(2010, 12, 1, 8)
    for i in range(invoices):
        for j in range(1 + i % 3):
            rows.append({"transaction_id": str(536000 + i), "product_id": ["85123A", "71053", "22728", "84406B"][(i + j) % 4],
                         "product_name": f"ITEM {(i + j) % 4}", "quantity": 1 + j, "event_time": t0 + timedelta(minutes=37 * i),
                         "unit_price": 2.55, "customer_id": str(12346 + i % 25), "country": "United Kingdom"})
    return pd.DataFrame(rows)


def fake_cleaning(monkeypatch, df):
    def run_cleaning(path, counts_path=None):
        stats = {"before_cleaning": len(df) + 5, "after_cleaning": len(df)}
        if counts_path:
            with open(counts_path, "w", encoding="utf-8") as fh:
                json.dump(stats, fh)
        return df, stats
    monkeypatch.setattr(M, "run_cleaning", run_cleaning)
    monkeypatch.setattr(M, "print_stats", lambda s: None)


def answers(*values):
    it = iter(values)
    return lambda prompt="": next(it)


# ------------------------------------------------------------------ settings
def good_paths(tmp_path):
    excel = tmp_path / "Online Retail.xlsx"
    excel.write_bytes(b"x")
    return {"excel": str(excel), "online_file": str(tmp_path / "online_sales_stream.csv")}


def test_ask_settings_defaults_and_hidden_password():
    s, p = M.ask_settings(answers("", "", "", "", "", ""), secret=lambda prompt: SECRET)
    assert s == {"host": "localhost", "port": "3306", "database": "retail_dw", "user": "root", "password": SECRET}
    assert p["online_file"].endswith("online_sales_stream.csv") and p["excel"].endswith("Online Retail.xlsx")


def test_validate_settings(tmp_path):
    paths = good_paths(tmp_path)
    s = {"host": "localhost", "port": "3306", "database": "retail_dw", "user": "root", "password": SECRET}
    assert M.validate_settings(dict(s), paths) == []
    bad = M.validate_settings({**s, "port": "99999", "database": "retail-dw; DROP", "host": "", "user": ""},
                              {"excel": str(tmp_path / "missing.xlsx"), "online_file": str(tmp_path / "no" / "x.csv")})
    assert len(bad) == 6 and not any(SECRET in p for p in bad)


# ------------------------------------------------------------------ prepared files
def test_sync_prepared_file(tmp_path):
    new = tmp_path / "new.csv"
    new.write_text("a\n1\n")
    target = tmp_path / "t.csv"
    assert M.sync_prepared_file(new, target, answers(), out=lambda *_: None) == "written"
    assert M.sync_prepared_file(new, target, answers(), out=lambda *_: None) == "reused"
    target.write_text("a\n2\n")
    with pytest.raises(M.PreparationError):
        M.sync_prepared_file(new, target, answers("no"), out=lambda *_: None)
    assert target.read_text() == "a\n2\n"                                   # not overwritten
    assert M.sync_prepared_file(new, target, answers("YES"), out=lambda *_: None) == "replaced"
    assert target.read_text() == "a\n1\n"


def test_line_endings_alone_do_not_count_as_a_difference(tmp_path):
    lf, crlf = tmp_path / "lf.csv", tmp_path / "crlf.csv"
    lf.write_bytes(b"transaction_id,quantity\n536365,6\n536366,2\n")
    crlf.write_bytes(b"transaction_id,quantity\r\n536365,6\r\n536366,2\r\n")
    assert M.same_content(str(crlf), str(lf)) and M.same_content(str(lf), str(crlf))
    before = lf.read_bytes()
    assert M.sync_prepared_file(str(crlf), str(lf), answers(), out=lambda *_: None) == "reused"
    assert lf.read_bytes() == before                                         # existing file untouched
    changed = tmp_path / "changed.csv"
    changed.write_bytes(b"transaction_id,quantity\r\n536365,7\r\n536366,2\r\n")   # a real value difference
    assert not M.same_content(str(changed), str(lf))
    with pytest.raises(M.PreparationError):
        M.sync_prepared_file(str(changed), str(lf), answers("no"), out=lambda *_: None)
    reordered = tmp_path / "reordered.csv"
    reordered.write_bytes(b"transaction_id,quantity\n536366,2\n536365,6\n")         # same rows, other order
    assert not M.same_content(str(reordered), str(lf))
    quoted = tmp_path / "quoted.csv"
    quoted.write_bytes(b'"transaction_id","quantity"\n536365,6\n536366,2\n')        # other quoting
    assert not M.same_content(str(quoted), str(lf))


def test_prepare_files_reuses_existing_modules_and_files(monkeypatch, tmp_path):
    fake_cleaning(monkeypatch, synthetic_clean_df())
    data = tmp_path / "Data"
    data.mkdir()
    online = data / "online_sales_stream.csv"
    log = []
    result, outcome = M.prepare_files("x.xlsx", str(online), str(data), confirm=answers(), out=log.append)
    assert set(outcome.values()) == {"written"} and len(outcome) == 5
    assert result["stats"]["periodic_groups"] == 48
    header = online.read_text(encoding="utf-8").splitlines()[0]
    assert header.split(",") == M.cfg.ONLINE_FILE_COLUMNS
    stamp = {p: p.stat().st_mtime_ns for p in data.iterdir()}
    _, again = M.prepare_files("x.xlsx", str(online), str(data), confirm=answers(), out=log.append)
    assert set(again.values()) == {"reused"} and {p: p.stat().st_mtime_ns for p in data.iterdir()} == stamp


# ------------------------------------------------------------------ schema
class SchemaConn:
    def __init__(self, tables):
        self.tables, self.closed = tables, False

    def cursor(self):
        conn = self

        class C:
            def execute(self, sql, params=()):
                self.rows = [(t,) for t in conn.tables]

            def fetchall(self):
                return self.rows

            def close(self):
                pass
        return C()

    def close(self):
        self.closed = True


def run_schema(tables, confirm, database="retail_dw", verify_ok=True):
    calls = []
    settings = {"host": "h", "port": 1, "user": "u", "password": SECRET, "database": database}
    M.prepare_schema(settings, lambda s: SchemaConn(tables), confirm=confirm, out=lambda *_: None,
                     verify=lambda s: calls.append("verify") or verify_ok,
                     create=lambda s, script: calls.append(("create", os.path.basename(script))) or True)
    return calls


def test_schema_complete_is_only_verified():
    assert run_schema(M.PROJECT_TABLES, answers()) == ["verify"]


def test_schema_empty_created_only_after_yes():
    assert run_schema([], answers("YES")) == [("create", "create_dw.sql"), "verify"]
    with pytest.raises(M.PreparationError, match="not confirmed"):
        run_schema([], answers("no"))
    with pytest.raises(M.PreparationError, match="STEP 0"):
        run_schema([], answers("YES"), database="other_db")


def test_schema_partial_or_failed_verification_stops():
    with pytest.raises(M.PreparationError, match="only some"):
        run_schema(["fact_sales", "dim_time"], answers("YES"))
    with pytest.raises(M.PreparationError, match="verification"):
        run_schema(M.PROJECT_TABLES, answers(), verify_ok=False)


# ------------------------------------------------------------------ staging load
def test_staging_sources_and_load(monkeypatch, tmp_path):
    fake_cleaning(monkeypatch, synthetic_clean_df())
    data = tmp_path / "Data"
    data.mkdir()
    result, _ = M.prepare_files("x.xlsx", str(data / "online_sales_stream.csv"), str(data), answers(), lambda *_: None)
    sources = M.staging_sources(result, str(data))
    assert [r[0] for r in sources["periodic_sales_data"]] == list(range(1, len(sources["periodic_sales_data"]) + 1))
    assert {r[8] for r in sources["periodic_sales_data"]} == set(range(48))
    assert len(sources["Dim_Store"]) == 5 and len(sources["Dim_Supplier"]) == 5

    calls = []
    monkeypatch.setattr(M.db, "fetch_one", lambda conn, sql, p=None: (0,))
    monkeypatch.setattr(M.sl, "load_table", lambda conn, t, c, rows: calls.append(t) or "insert")
    M.load_staging(object(), sources, out=lambda *_: None)
    assert calls == [t for t, _ in M.sl.TABLE_SPECS]

    monkeypatch.setattr(M.sl, "load_table", lambda conn, t, c, rows: "stop" if t == "Dim_Time" else "skip")
    with pytest.raises(M.PreparationError, match="Dim_Time"):
        M.load_staging(object(), sources, out=lambda *_: None)

    # restart: periodic rows already released -> compared without the released flag, not reloaded
    periodic = sources["periodic_sales_data"]
    monkeypatch.setattr(M.db, "fetch_one", lambda conn, sql, p=None: (17,))
    monkeypatch.setattr(M.sl, "count_rows", lambda conn, t: len(periodic))
    monkeypatch.setattr(M.sl, "db_rows", lambda conn, t, c: [r[:-1] for r in periodic])
    calls.clear()
    monkeypatch.setattr(M.sl, "load_table", lambda conn, t, c, rows: calls.append(t) or "skip")
    M.load_staging(object(), sources, out=lambda *_: None)
    assert "periodic_sales_data" not in calls and len(calls) == 5
    monkeypatch.setattr(M.sl, "db_rows", lambda conn, t, c: [r[:-1] for r in periodic[1:]])
    with pytest.raises(M.PreparationError, match="in use but differs"):
        M.load_staging(object(), sources, out=lambda *_: None)


# ------------------------------------------------------------------ connections per thread
class Conn:
    made = []

    def __init__(self):
        self.closed = False
        Conn.made.append(self)

    def close(self):
        self.closed = True


def test_each_thread_gets_its_own_connection(monkeypatch):
    seen = {}
    monkeypatch.setattr(M, "MySQLPartitionReader", lambda conn, table, cols: seen.setdefault(table, conn) and
                        type("R", (), {"partition_count": 1, "read_partition": lambda self, k: []})())
    monkeypatch.setattr(M, "MySQLWarehouse", lambda conn: seen.setdefault("warehouse", conn))
    monkeypatch.setattr(M, "MySQLShedStore", lambda conn: seen.setdefault("shed", conn))
    monkeypatch.setattr(M, "MySQLStagingSource", lambda conn: seen.setdefault("staging", conn))
    monkeypatch.setattr(M, "Pipeline", lambda *a, **k: "pipeline")
    Conn.made = []
    pipeline, conns = M.build_runtime({"database": "retail_dw"}, M.RunControl(), "x.csv", lambda s: Conn())
    assert len({id(c) for c in conns.values()}) == 3
    assert seen["staging"] is conns["periodic"]
    assert seen["customer_master_data"] is conns["reader"] is seen["product_master_data"]
    assert seen["warehouse"] is conns["loader"] is seen["shed"]

    def broken(conn):
        raise RuntimeError("cannot read")
    monkeypatch.setattr(M, "MySQLStagingSource", broken)
    Conn.made = []
    with pytest.raises(RuntimeError):
        M.build_runtime({"database": "retail_dw"}, M.RunControl(), "x.csv", lambda s: Conn())
    assert Conn.made and all(c.closed for c in Conn.made)                  # nothing left open


# ------------------------------------------------------------------ commands
def test_command_loop_messages_and_quit():
    control = M.RunControl()
    out = []
    M.command_loop(control, answers("periodic", "fly", "speed peak 100", "peak", "status", "quit", "never"), out.append)
    text = "\n".join(out)
    assert "form mode = periodic" in text and "commands:" in text and "peak speed = 100" in text
    assert "arrival mode = peak (100 t/s" in text and "still on shed disk" in text and "stopping" in text
    assert control.form == "periodic"


def test_command_loop_end_of_input_means_quit():
    def eof(prompt=""):
        raise EOFError
    out = []
    M.command_loop(M.RunControl(), eof, out.append)
    assert "quit" in out


# ------------------------------------------------------------------ main(): order, failures, honesty
class FakePipeline:
    def __init__(self, log, errors=(), loaded=True):
        self.log, self._errors, self.loaded = log, list(errors), loaded

    def restart_summary(self):
        return "restart checks: none"

    def start(self):
        self.log.append("start")

    def shutdown(self, timeout=None):
        self.log.append("shutdown")
        return {}

    def errors(self):
        return self._errors

    def all_data_loaded(self):
        return self.loaded

    def snapshot(self):
        return {"online_sent": 5, "online_skipped_loaded": 0, "groups_released": 48, "facts_loaded": 9,
                "unmatched": 0, "shed_pending": 0}


def run_main(monkeypatch, tmp_path, *, prep_error=None, errors=(), loaded=True, commands=("status", "quit")):
    log, out = [], []
    paths = good_paths(tmp_path)
    monkeypatch.setattr(M, "prepare_files", lambda *a, **k: (log.append("prepare_files") or
                                                             (_ for _ in ()).throw(prep_error)) if prep_error else
                        (log.append("prepare_files") or ({}, {})))
    monkeypatch.setattr(M, "prepare_schema", lambda *a, **k: log.append("prepare_schema"))
    monkeypatch.setattr(M, "staging_sources", lambda result: {})
    monkeypatch.setattr(M, "load_staging", lambda conn, src, out=None: log.append("load_staging"))
    conns = {"periodic": Conn(), "reader": Conn(), "loader": Conn()}
    monkeypatch.setattr(M, "build_runtime", lambda *a: (log.append("build_runtime") or
                                                        (FakePipeline(log, errors, loaded), conns)))
    monkeypatch.setattr(M, "MySQLShedStore", lambda conn: type("S", (), {"totals": lambda self: {
        "shed_peak": 3, "shed_non_peak": 0, "recovered": 3}})())

    def record_out(*parts):
        text = " ".join(str(p) for p in parts)
        out.append(text)
        if "RUN SETTINGS" in text:
            log.append("settings printed")
    prompts = iter(["", "", "", "", paths["online_file"], paths["excel"]])
    code = M.main([], ask=lambda p="": next(prompts), secret=lambda p: SECRET, out=record_out,
                  connect=lambda s: Conn(), read_command=answers(*commands))
    return code, log, "\n".join(out), conns


def test_main_order_and_clean_finish(monkeypatch, tmp_path):
    code, log, text, conns = run_main(monkeypatch, tmp_path)
    assert code == 0
    assert log == ["prepare_files", "prepare_schema", "load_staging", "build_runtime", "settings printed", "start", "shutdown"]
    for part in ("Stream arrival mode : peak", "One simulated hour  : 60 seconds", "Stream buffer limit : 1,000",
                 "Peak speed          : 80", "Non-peak speed      : 10", "Section 16 bonus not used",
                 "RUN COMPLETED", "shed in peak 3", "All database connections closed."):
        assert part in text
    assert SECRET not in text
    assert all(c.closed for c in conns.values())


def test_main_preparation_failure_starts_nothing(monkeypatch, tmp_path):
    code, log, text, conns = run_main(monkeypatch, tmp_path, prep_error=M.PreparationError("files differ"))
    assert code == 1 and log == ["prepare_files"]
    assert "PREPARATION FAILED: files differ" in text and "No thread was started" in text
    assert "COMPLETED" not in text


def test_main_runtime_error_is_reported_not_success(monkeypatch, tmp_path):
    code, log, text, conns = run_main(monkeypatch, tmp_path, errors=["MeshJoinThread: lost connection"], loaded=False)
    assert code == 1 and "RUN STOPPED WITH ERRORS" in text and "RUN COMPLETED" not in text
    assert "shutdown" in log and all(c.closed for c in conns.values())


def test_main_quit_before_everything_loaded(monkeypatch, tmp_path):
    code, log, text, conns = run_main(monkeypatch, tmp_path, loaded=False, commands=("quit",))
    assert code == 0 and "closed before all data was loaded" in text and "RUN COMPLETED" not in text


def test_main_invalid_settings_exit_2(monkeypatch, tmp_path):
    prompts = iter(["", "notaport", "", "", str(tmp_path / "o.csv"), str(tmp_path / "missing.xlsx")])
    out = []
    code = M.main([], ask=lambda p="": next(prompts), secret=lambda p: SECRET, out=out.append)
    assert code == 2 and any("port" in o for o in out) and not any(SECRET in o for o in out)


# ------------------------------------------------------------------ main() with the real threads (fake storage)
def test_main_with_real_pipeline_threads(monkeypatch, tmp_path):
    loader = f7.FakeLoader()
    staging = f7.FakeStaging(f7.staging_rows([40, 40, 40]))
    store = f7.FakeShedStore(loader, staging)
    paths = good_paths(tmp_path)
    f7.write_online_csv(paths["online_file"], 120)
    holder = {}

    def build_runtime(settings, control, online_file, connect):
        control.hour_seconds = 0.2
        with control._lock:
            control._speeds = {"peak": 3000.0, "non-peak": 3000.0}
        buf, join = f7.make_join(30, 10)
        p = M.Pipeline(control, buf, join, loader, store, staging, online_file, idle_wait=0.01, retry_wait=0)
        holder["p"] = p
        return p, {"periodic": Conn(), "reader": Conn(), "loader": Conn()}

    monkeypatch.setattr(M, "prepare_files", lambda *a, **k: ({}, {}))
    monkeypatch.setattr(M, "prepare_schema", lambda *a, **k: None)
    monkeypatch.setattr(M, "staging_sources", lambda r: {})
    monkeypatch.setattr(M, "load_staging", lambda *a, **k: None)
    monkeypatch.setattr(M, "build_runtime", build_runtime)
    monkeypatch.setattr(M, "MySQLShedStore", lambda conn: store)

    def commands(prompt=""):
        commands.n += 1
        if commands.n == 1:
            assert holder["p"].periodic_thread.done.wait(10)       # wait for all groups (peak: some shed)
            return "non-peak"
        end = time.time() + 15
        while time.time() < end and not holder["p"].all_data_loaded():
            time.sleep(0.02)
        return "quit"
    commands.n = 0
    out = []
    prompts = iter(["", "", "", "", paths["online_file"], paths["excel"]])
    code = M.main([], ask=lambda p="": next(prompts), secret=lambda p: SECRET, out=out.append,
                  connect=lambda s: Conn(), read_command=commands)
    text = "\n".join(str(o) for o in out)
    assert code == 0 and "RUN COMPLETED" in text, text[-800:]
    assert set(loader.loaded) == {f"ON-{i}" for i in range(1, 121)} | {f"PE-{i}" for i in range(1, 121)}
    assert len(loader.order) == 240 and store.pending_count() == 0
    assert not any(t.is_alive() for t in (holder["p"].online_thread, holder["p"].periodic_thread,
                                          holder["p"].meshjoin_thread))


# ------------------------------------------------------------------ launcher
@pytest.mark.skipif(not os.path.exists(os.path.join(PROJECT, "main.py")),
                    reason="root launcher not part of the submission ZIP; the program is Mesh-Join/main.py")
def test_root_launcher_runs_mesh_join_main():
    r = subprocess.run([sys.executable, os.path.join(PROJECT, "main.py"), "--help"], capture_output=True, text=True,
                       cwd=PROJECT, timeout=120)
    assert r.returncode == 0 and "--peak" in r.stdout and "--hour-seconds" in r.stdout
