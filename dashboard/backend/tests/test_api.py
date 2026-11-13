"""Dashboard backend tests (no MySQL): read-only guarantees, status freshness, caching, no credentials.
Run:  py -m pytest dashboard/backend/tests -q"""
import json
import os
import sys
import time

import pytest
from fastapi.testclient import TestClient

HERE = os.path.dirname(os.path.abspath(__file__))
BACKEND = os.path.dirname(HERE)
PROJECT = os.path.dirname(os.path.dirname(BACKEND))
sys.path.insert(0, BACKEND)
import analytics as an  # noqa: E402
import app as api  # noqa: E402
import queries  # noqa: E402
import readonly_db as ro  # noqa: E402
from status_reader import read_status  # noqa: E402

SECRET = "pw-Never-Print-123"
SETTINGS = {"host": "localhost", "port": 3306, "user": "root", "password": SECRET, "database": "retail_dw_test"}


# ------------------------------------------------------------------ SQL guard
@pytest.mark.parametrize("sql", [
    "SELECT COUNT(*) FROM Fact_Sales",
    "with a as (select 1 as x) select x from a",
    "SELECT DATE_FORMAT(shed_time, '%Y-%m-%d %H:%i') AS minute FROM shed_table",
    "SELECT 'please update or delete' AS note",
])
def test_guard_accepts_reads(sql):
    assert ro.assert_read_only_sql(sql)


@pytest.mark.parametrize("sql", [
    "INSERT INTO Fact_Sales VALUES (1)", "UPDATE Fact_Sales SET revenue = 0", "DELETE FROM Dim_Time",
    "DROP TABLE Fact_Sales", "TRUNCATE TABLE shed_table", "CREATE TABLE x (a int)", "ALTER TABLE x ADD y int",
    "SELECT 1; DROP TABLE Fact_Sales", "SELECT * FROM Fact_Sales INTO OUTFILE 'x'", "SELECT * FROM t FOR UPDATE",
    "SET SESSION TRANSACTION READ WRITE", "USE retail_dw", "CALL p()", "REPLACE INTO t VALUES (1)",
    "create view v as select 1", "drop view if exists STORE_QUARTERLY_SALES", "  ", "LOCK TABLES t WRITE",
])
def test_guard_rejects_everything_else(sql):
    with pytest.raises(ro.ReadOnlyViolation):
        ro.assert_read_only_sql(sql)


def test_project_olap_statements_pass_the_guard_and_q20_never_creates():
    stmts = an.load_statements(os.path.join(PROJECT, "Queries-DW", "olap_queries.sql"), PROJECT)
    for qid in list(an.CATALOG) :
        if qid != "Q20":
            ro.assert_read_only_sql(stmts[qid])
    ro.assert_read_only_sql(stmts["Q20_view_select"])
    definition = ro.assert_read_only_sql(stmts["Q20_definition"])
    assert definition.lower().startswith("select s.store_name") and "create" not in definition.lower()
    assert definition.endswith("order by store_name, year, quarter")


# ------------------------------------------------------------------ ReadOnlyDB
class FakeCursor:
    def __init__(self, conn):
        self.conn, self.description, self._rows = conn, [("x",)], []

    def execute(self, sql, params=()):
        self.conn.log.append(sql)
        if sql.startswith("SELECT @@session.transaction_read_only, DATABASE()"):
            self._rows = [(self.conn.read_only, self.conn.database)]
        elif "AS read_only, DATABASE() AS db" in sql:
            self.description = [("read_only",), ("db",), ("version",)]
            self._rows = [(1, self.conn.database, "8.0.40")]
        else:
            self.description = [("n",)]
            self._rows = [(7,)]

    def fetchone(self):
        return self._rows[0]

    def fetchall(self):
        return self._rows

    def close(self):
        pass


class FakeConn:
    def __init__(self, database="retail_dw_test", read_only=1):
        self.database, self.read_only, self.log, self.closed = database, read_only, [], False

    def cursor(self):
        return FakeCursor(self)

    def rollback(self):
        self.log.append("ROLLBACK")

    def commit(self):
        raise AssertionError("the dashboard must never commit")

    def is_connected(self):
        return not self.closed

    def close(self):
        self.closed = True


def test_session_is_read_only_before_any_query_and_never_commits():
    conn = FakeConn()
    db = ro.ReadOnlyDB(SETTINGS, connect=lambda s: conn)
    assert db.scalar("SELECT COUNT(*) FROM Fact_Sales") == 7
    assert conn.log[0] == "SET SESSION TRANSACTION READ ONLY"
    assert conn.log[1].startswith("SELECT @@session.transaction_read_only")
    assert conn.log[2] == "ROLLBACK" and conn.log[-1] == "ROLLBACK"          # fresh snapshot, nothing left open
    assert db.check() == {"database": "retail_dw_test", "read_only_session": True, "server_version": "8.0.40"}


def test_refuses_wrong_database_or_writable_session():
    for conn in (FakeConn(database="retail_dw"), FakeConn(read_only=0)):
        db = ro.ReadOnlyDB(SETTINGS, connect=lambda s, c=conn: c)
        with pytest.raises(ro.DatabaseUnavailable):
            db.scalar("SELECT 1")
        assert conn.closed


def test_write_statement_never_reaches_mysql():
    conn = FakeConn()
    db = ro.ReadOnlyDB(SETTINGS, connect=lambda s: conn)
    with pytest.raises(ro.ReadOnlyViolation):
        db.query("DELETE FROM Fact_Sales")
    assert conn.log == []


class Zero(dict):
    def __missing__(self, key):
        return 0


class GuardOnlyDB:
    """Checks every statement the query module would send; returns empty/zero results."""
    database = "retail_dw_test"

    def __init__(self):
        self.statements = []

    def query(self, sql, params=()):
        self.statements.append(ro.assert_read_only_sql(sql))
        return [], []

    def rows(self, sql, params=()):
        self.query(sql, params)
        return []

    def one(self, sql, params=()):
        self.query(sql, params)
        return Zero()

    def scalar(self, sql, params=()):
        self.query(sql, params)
        return 0

    def table_exists(self, name):
        return True

    def view_exists(self, name):
        return False


def test_every_dashboard_query_is_read_only(tmp_path):
    db = GuardOnlyDB()
    queries.overview(db)
    queries.pipeline_db(db, str(tmp_path))
    queries.shedding(db)
    queries.warehouse(db)
    assert len(db.statements) > 20
    source = open(os.path.join(BACKEND, "queries.py"), encoding="utf-8").read().upper()
    for word in ("INSERT ", "UPDATE ", "DELETE ", "DROP ", "TRUNCATE ", "ALTER ", "CREATE "):
        assert word not in source, word


# ------------------------------------------------------------------ status file
def write_status(path, state, age, database="retail_dw_test"):
    doc = {"schema": 1, "state": state, "written_at": "2026-11-13T10:00:00+05:00", "written_at_epoch": time.time() - age,
           "interval_seconds": 2.0, "pid": 4242, "database": database, "load_mode": "direct", "form_mode": "both",
           "arrival_mode": "peak", "current_speed": 80.0, "snapshot": {"records_in_h": 1500, "buffer": {"total": 10, "capacity": 1000}}}
    path.write_text(json.dumps(doc), encoding="utf-8")


def test_status_states(tmp_path):
    p = tmp_path / "pipeline_status.json"
    assert read_status(str(p), "retail_dw_test")["state"] == "not_available"
    write_status(p, "running", age=1)
    s = read_status(str(p), "retail_dw_test")
    assert s["state"] == "running" and s["is_running"] and s["database_matches"] and "pid" not in s["status"]
    write_status(p, "running", age=120)
    s = read_status(str(p), "retail_dw_test")
    assert s["state"] == "stopped" and not s["is_running"] and "not running" in s["message"]
    for final in ("completed", "stopped", "error"):
        write_status(p, final, age=5000)
        assert read_status(str(p), "retail_dw_test")["state"] == final
    write_status(p, "running", age=1, database="retail_dw")
    assert read_status(str(p), "retail_dw_test")["database_matches"] is False
    p.write_text("{not json", encoding="utf-8")
    assert read_status(str(p), "retail_dw_test")["state"] == "not_available"


# ------------------------------------------------------------------ API
class CountingDB(GuardOnlyDB):
    def check(self):
        return {"database": self.database, "read_only_session": True, "server_version": "8.0.40"}

    def query(self, sql, params=()):
        super().query(sql, params)
        return ["store_name", "total_sales"], [("Online", 10.5), ("London Bridge", 4.0)]


def make_client(tmp_path, db=None, ttl=None):
    db = db or CountingDB()
    stmts = an.load_statements(os.path.join(PROJECT, "Queries-DW", "olap_queries.sql"), PROJECT)
    cache = an.AnalyticsCache(db, stmts, ttl_seconds=300, ids=["Q2", "Q20"])
    app = api.create_app(db, cache, str(tmp_path / "pipeline_status.json"), str(tmp_path), ttl=ttl)
    return TestClient(app), db, cache


def test_only_get_endpoints_and_no_control_routes(tmp_path):
    client, _, _ = make_client(tmp_path)
    routes = [r for r in client.app.routes if getattr(r, "path", "").startswith("/api")]
    assert len(routes) == 7
    for r in routes:
        assert r.methods <= {"GET", "HEAD"}, r.path
        assert not any(w in r.path for w in ("start", "stop", "reset", "run", "command", "delete"))
    for method in (client.post, client.put, client.delete, client.patch):
        assert method("/api/overview").status_code == 405


def test_responses_name_database_and_expose_no_credentials(monkeypatch, tmp_path):
    monkeypatch.setattr(queries, "overview", lambda db: {"kpis": {"facts": 397884}})
    monkeypatch.setattr(queries, "pipeline_db", lambda db, d: {"total_facts": 397884})
    monkeypatch.setattr(queries, "shedding", lambda db: {"summary": {"total": 70413}})
    monkeypatch.setattr(queries, "warehouse", lambda db: {"tables": []})
    client, _, cache = make_client(tmp_path)
    bodies = []
    for path in ("/api/health", "/api/overview", "/api/pipeline", "/api/shedding", "/api/warehouse",
                 "/api/analytics", "/api/verify/protected"):
        r = client.get(path)
        assert r.status_code == 200, path
        assert r.json()["meta"]["database"] == "retail_dw_test" and r.json()["meta"]["read_only"] is True
        bodies.append(r.text)
    cache.wait(10)
    bodies.append(client.get("/api/analytics").text)
    text = "\n".join(bodies).lower()
    assert SECRET.lower() not in text and "password" not in text and '"user"' not in text
    assert client.get("/api/overview").json()["pipeline"]["state"] == "not_available"


def test_overview_is_cached_between_refreshes(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(queries, "overview", lambda db: calls.append(1) or {"kpis": {}})
    client, _, _ = make_client(tmp_path, ttl={"overview": 60})
    first = client.get("/api/overview").json()["meta"]
    second = client.get("/api/overview").json()["meta"]
    assert len(calls) == 1 and first["served_from_cache"] is False and second["served_from_cache"] is True
    assert first["computed_at"] == second["computed_at"]


def test_database_failure_is_reported_not_invented(monkeypatch, tmp_path):
    def down(db):
        raise ro.DatabaseUnavailable("Can't connect to MySQL server on 'localhost:3306'")
    monkeypatch.setattr(queries, "overview", down)
    client, _, _ = make_client(tmp_path)
    r = client.get("/api/overview")
    assert r.status_code == 503 and r.json()["error"] == "Database connection failed" and "data" not in r.json()


def test_analytics_computed_once_cached_and_refreshed_on_request(tmp_path):
    client, db, cache = make_client(tmp_path)
    first = client.get("/api/analytics").json()["data"]
    assert first["total"] == 2
    cache.wait(10)
    ready = client.get("/api/analytics").json()["data"]
    assert ready["ready"] == 2 and not ready["computing"] and ready["oldest_computed_at"]
    q20 = ready["queries"]["Q20"]
    assert q20["columns"] == ["store_name", "total_sales"] and q20["total_rows"] == 2
    assert "not present" in q20["source"]                                   # view absent -> definition SELECT, nothing created
    n = len(db.statements)
    client.get("/api/analytics")
    client.get("/api/analytics")
    assert len(db.statements) == n and cache.runs == 1                      # no recomputation on refresh
    client.get("/api/analytics?refresh=1")
    cache.wait(10)
    assert cache.runs == 2 and len(db.statements) == n + 2
    assert all("create" not in s.lower() and "drop" not in s.lower() for s in db.statements)


def test_protected_snapshot_detects_changes():
    class Counted:
        def __init__(self):
            self.n = 5

        def rows(self, sql, params=()):
            return [{"name": "Fact_Sales"}] if "BASE TABLE" in sql else []

        def scalar(self, sql, params=()):
            return self.n
    d = Counted()
    snap = api.ProtectedSnapshot({"retail_dw": d, "missing_db": None})
    assert snap.compare()["all_unchanged"] is True
    d.n = 6
    out = snap.compare()
    assert out["all_unchanged"] is False and out["databases"]["retail_dw"]["unchanged"] is False
    assert out["databases"]["missing_db"] == {"available": False, "unchanged": True, "before": None, "now": None}


def test_backend_source_contains_no_credentials():
    for name in os.listdir(BACKEND):
        if name.endswith((".py", ".json", ".txt", ".example")):
            text = open(os.path.join(BACKEND, name), encoding="utf-8").read()
            assert not __import__("re").search(r"password\s*=\s*['\"][^'\"]+['\"]", text, flags=2), name
