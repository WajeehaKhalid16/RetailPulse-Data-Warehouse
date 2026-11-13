"""
Read-only MySQL access for the dashboard.

Two independent protections:
  1. every connection runs  SET SESSION TRANSACTION READ ONLY  and verifies it - MySQL itself then
     rejects INSERT / UPDATE / DELETE / DDL from this session;
  2. every statement must pass assert_read_only_sql(): a single SELECT / WITH statement with no
     data-changing or session-changing keyword.
The database is fixed when the object is created and verified with SELECT DATABASE(); it is never switched.
"""

import re
import threading
from datetime import date, datetime, timedelta
from decimal import Decimal

FORBIDDEN = re.compile(
    r"\b(insert|update|delete|drop|truncate|alter|create|grant|revoke|rename|replace|call|load|handler|lock|"
    r"unlock|set|use|commit|rollback|savepoint|outfile|dumpfile|kill|shutdown|into)\b", re.I)


class ReadOnlyViolation(Exception):
    pass


class DatabaseUnavailable(Exception):
    pass


def assert_read_only_sql(sql):
    text = " ".join(sql.split())
    lowered = text.lower()
    if not (lowered.startswith("select ") or lowered.startswith("with ")):
        raise ReadOnlyViolation(f"only SELECT / WITH statements are allowed: {text[:60]}")
    if ";" in text.rstrip(";"):
        raise ReadOnlyViolation("multiple statements are not allowed")
    without_strings = re.sub(r"'[^']*'", "''", lowered)
    bad = FORBIDDEN.search(without_strings)
    if bad:
        raise ReadOnlyViolation(f"keyword '{bad.group(1)}' is not allowed in dashboard queries")
    if re.search(r"\bfor\s+(update|share)\b", without_strings):
        raise ReadOnlyViolation("locking reads are not allowed")
    return text


def clean(value):
    """MySQL value -> JSON-safe value."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", "replace")
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, timedelta):
        return value.total_seconds()
    return value


def default_connect(settings):
    import mysql.connector
    return mysql.connector.connect(host=settings["host"], port=settings["port"], user=settings["user"],
                                   password=settings["password"], database=settings["database"], autocommit=False)


class ReadOnlyDB:
    def __init__(self, settings, connect=default_connect):
        self._settings, self._connect = dict(settings), connect
        self.database = settings["database"]
        self._conn = None
        self._lock = threading.RLock()

    # ------------------------------------------------------------ connection
    def _open(self):
        conn = self._connect(self._settings)
        cur = conn.cursor()
        try:
            cur.execute("SET SESSION TRANSACTION READ ONLY")
            cur.execute("SELECT @@session.transaction_read_only, DATABASE()")
            read_only, name = cur.fetchone()
        finally:
            cur.close()
        name = clean(name)
        if int(read_only) != 1 or name != self.database:
            conn.close()
            raise DatabaseUnavailable(f"refusing connection: read_only={read_only}, database={name!r}, "
                                      f"expected read-only session on {self.database!r}")
        return conn

    def _connection(self):
        if self._conn is not None:
            try:
                if self._conn.is_connected():
                    return self._conn
            except Exception:  # noqa: BLE001
                pass
            self._conn = None
        self._conn = self._open()
        return self._conn

    def close(self):
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except Exception:  # noqa: BLE001
                    pass
                self._conn = None

    # ------------------------------------------------------------ queries
    def query(self, sql, params=()):
        """Returns (column names, rows). Rows are JSON-safe tuples. A fresh snapshot is used for every call."""
        text = assert_read_only_sql(sql)
        with self._lock:
            for attempt in (1, 2):
                try:
                    conn = self._connection()
                    conn.rollback()                      # end the previous read snapshot (REPEATABLE READ)
                    cur = conn.cursor()
                    try:
                        cur.execute(text, tuple(params))
                        rows = cur.fetchall()
                        columns = [d[0] for d in cur.description]
                    finally:
                        cur.close()
                    conn.rollback()
                    return columns, [tuple(clean(v) for v in r) for r in rows]
                except ReadOnlyViolation:
                    raise
                except Exception as e:  # noqa: BLE001
                    self._conn = None
                    if attempt == 2:
                        raise DatabaseUnavailable(str(e)) from e

    def rows(self, sql, params=()):
        columns, rows = self.query(sql, params)
        return [dict(zip(columns, r)) for r in rows]

    def one(self, sql, params=()):
        rows = self.rows(sql, params)
        return rows[0] if rows else {}

    def scalar(self, sql, params=()):
        _, rows = self.query(sql, params)
        return rows[0][0] if rows else None

    def table_exists(self, name):
        return bool(self.scalar("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() "
                                "AND LOWER(TABLE_NAME) = %s", (name.lower(),)))

    def view_exists(self, name):
        return bool(self.scalar("SELECT COUNT(*) FROM information_schema.VIEWS WHERE TABLE_SCHEMA = DATABASE() "
                                "AND LOWER(TABLE_NAME) = %s", (name.lower(),)))

    def check(self):
        """Connection facts for the health panel (no credentials)."""
        row = self.one("SELECT @@session.transaction_read_only AS read_only, DATABASE() AS db, VERSION() AS version")
        return {"database": row["db"], "read_only_session": int(row["read_only"]) == 1, "server_version": row["version"]}
