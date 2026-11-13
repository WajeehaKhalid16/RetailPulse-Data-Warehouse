"""
Start the RetailPulse dashboard API (read only).

    py dashboard/backend/run_api.py                      database: retail_dw_test (default), port 8000
    py dashboard/backend/run_api.py --database retail_dw_bonus_test --port 8001

Connection details are asked at start (password hidden) - nothing is read from or written to a file,
and nothing is sent to the browser. The database is fixed for the lifetime of the process.
The API listens on 127.0.0.1 only. It never starts or controls the pipeline.
"""

import argparse
import getpass
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import uvicorn  # noqa: E402

from analytics import AnalyticsCache, load_statements  # noqa: E402
from app import PROJECT_DIR, ProtectedSnapshot, create_app  # noqa: E402
from readonly_db import DatabaseUnavailable, ReadOnlyDB  # noqa: E402

PROTECTED = ["retail_dw", "retail_dw_test", "retail_dw_query_test", "retail_dw_bonus_test"]


def ask(prompt, default):
    text = input(f"{prompt} [{default}]: ").strip()
    return text if text else default


def main(argv=None):
    p = argparse.ArgumentParser(description="RetailPulse dashboard API (read only)")
    p.add_argument("--database", default="retail_dw_test", help="database to show (default retail_dw_test)")
    p.add_argument("--port", type=int, default=8000, help="API port on 127.0.0.1 (default 8000)")
    p.add_argument("--status-file", default=os.path.join(PROJECT_DIR, "logs", "pipeline_status.json"),
                   help="status file written by main.py --status-file (default logs/pipeline_status.json)")
    p.add_argument("--analytics-ttl", type=float, default=300.0, help="seconds before analytics are recomputed (default 300)")
    p.add_argument("--verify-protected", action="store_true",
                   help="also take read-only row-count snapshots of the four project databases at start, "
                        "for /api/verify/protected")
    args = p.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z0-9_]{1,64}", args.database):
        p.error("database name may only contain letters, digits and _")

    print("RetailPulse | Data Warehouse Monitoring - API (read only)")
    settings = {"host": ask("MySQL host", "localhost"), "port": int(ask("MySQL port", "3306")),
                "user": ask("MySQL user name", "root"), "database": args.database}
    print(f"Database (fixed for this session): {args.database}")
    settings["password"] = getpass.getpass("MySQL password (hidden): ")

    db = ReadOnlyDB(settings)
    try:
        info = db.check()
    except DatabaseUnavailable as e:
        print(f"ERROR: cannot open a read-only session on '{args.database}': {e}")
        return 1
    print(f"Connected: database '{info['database']}', read-only session: {info['read_only_session']}, "
          f"MySQL {info['server_version']}")

    statements = load_statements(os.path.join(PROJECT_DIR, "Queries-DW", "olap_queries.sql"), PROJECT_DIR)
    analytics = AnalyticsCache(ReadOnlyDB(settings), statements, ttl_seconds=args.analytics_ttl)
    protected = None
    if args.verify_protected:
        dbs = {}
        for name in PROTECTED:
            candidate = ReadOnlyDB({**settings, "database": name})
            try:
                candidate.check()
                dbs[name] = candidate
            except DatabaseUnavailable:
                dbs[name] = None
        protected = ProtectedSnapshot(dbs)
        print("Protected-database snapshot taken (read only): "
              + ", ".join(f"{n}: {'ok' if d else 'not available'}" for n, d in dbs.items()))

    app = create_app(db, analytics, args.status_file, PROJECT_DIR, protected=protected)
    print(f"API: http://127.0.0.1:{args.port}/api/health   (Ctrl+C to stop)")
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")
    return 0


if __name__ == "__main__":
    sys.exit(main())
