"""Shared safety helpers for the dashboard demo database (retail_dw_dashboard_demo only)."""
import getpass
import os
import sys

PROJECT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(PROJECT, "Mesh-Join"))
sys.path.insert(0, os.path.join(PROJECT, "tests"))
import database as db  # noqa: E402
import integration_dw_real as idr  # noqa: E402  (read_only_connection, fresh_counts)

DEMO_DB = "retail_dw_dashboard_demo"
PROTECTED = ["retail_dw", "retail_dw_test", "retail_dw_query_test", "retail_dw_bonus_test"]
STATUS_FILE = os.path.join(PROJECT, "logs", "pipeline_status.json")


def assert_demo(name):
    if name != DEMO_DB or name in PROTECTED:
        raise SystemExit(f"Refusing: these scripts work only on '{DEMO_DB}', not on {name!r}.")


def ask_connection():
    q = lambda p, d: (input(f"{p} [{d}]: ").strip() or d)  # noqa: E731
    base = {"host": q("MySQL host", "localhost"), "port": int(q("MySQL port", "3306")), "user": q("MySQL user name", "root")}
    print(f"Database (fixed): {DEMO_DB}")
    base["password"] = getpass.getpass("MySQL password (hidden): ")
    return base


class ProtectedCheck:
    """Row counts of the four protected databases through READ ONLY sessions, before and after."""

    def __init__(self, base):
        self.conns = {}
        for name in PROTECTED:
            try:
                self.conns[name] = idr.read_only_connection({**base, "database": name})
            except db.MySQLError:
                self.conns[name] = None
        self.before = {n: self._counts(c) for n, c in self.conns.items()}
        for n, b in self.before.items():
            print(f"  protected {n} (read-only): {b if b is not None else 'not available'}")

    @staticmethod
    def _counts(conn):
        if conn is None:
            return None
        try:
            return idr.fresh_counts(conn)
        except db.MySQLError:
            return None

    def verify(self):
        ok = True
        for n, c in self.conns.items():
            same = self._counts(c) == self.before[n]
            ok = ok and same
            print(f"  {'PASS' if same else 'FAIL'}  {n} unchanged")
            if c is not None:
                c.rollback()
                c.close()
        return ok
