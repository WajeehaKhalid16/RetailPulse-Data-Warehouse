"""
Create and load the isolated demo database  retail_dw_dashboard_demo  (and nothing else).

    py dashboard/demo/setup_demo_db.py

Uses the project's own files, unchanged:
  * Create-DW/create_dw.sql   (only the database name is replaced, in memory)
  * database.verify_schema    (schema check)
  * staging_loader load + verify  (Master Data, Dim_Store, Dim_Supplier, Dim_Time and the 48 periodic
    groups, from the cleaned UCI Online Retail file)
The four protected databases are opened READ ONLY and their row counts are compared before and after.
Running it again resets the demo database (after you type its name).
"""
import re
import sys

from demo_common import DEMO_DB, ProtectedCheck, ask_connection, assert_demo, db

import staging_loader as sl  # noqa: E402
from main import CREATE_SCRIPT  # noqa: E402


def demo_statements():
    with open(CREATE_SCRIPT, encoding="utf-8") as f:
        statements = db.split_sql_script(f.read())
    out = []
    for s in statements:
        if s.upper().startswith("CREATE DATABASE") or s.upper().startswith("USE "):
            s = re.sub(r"\bretail_dw\b", DEMO_DB, s, count=1)
        if re.search(r"\bretail_dw(_test|_query_test|_bonus_test)?\b", s):
            raise SystemExit(f"Refusing: a statement names a protected database: {s[:70]}")
        out.append(s)
    if [s.split()[1] for s in out if s.upper().startswith("USE ")] != [DEMO_DB]:
        raise SystemExit("Refusing: the script would not USE the demo database.")
    return out


def main():
    assert_demo(DEMO_DB)
    statements = demo_statements()
    base = ask_connection()
    settings = {**base, "database": DEMO_DB}
    print("Protected databases before:")
    guard = ProtectedCheck(base)

    server = db.connect(base)
    try:
        print(f"Existing objects in '{DEMO_DB}':")
        db.describe_existing(server, DEMO_DB)
        typed = input(f"This creates '{DEMO_DB}' and DROPS/recreates the project tables inside it only. "
                      f"Type the database name to confirm: ").strip()
        if typed != DEMO_DB:
            print("Cancelled. Nothing was changed.")
            return 1
        cur = server.cursor()
        for i, s in enumerate(statements, 1):
            cur.execute(s)
            if cur.with_rows:
                cur.fetchall()
        cur.execute("SELECT DATABASE()")
        current = cur.fetchone()[0]
        server.commit()
        cur.close()
        print(f"  {len(statements)} schema statements executed; current database: {current}")
        if current != DEMO_DB:
            raise SystemExit("Refusing to continue: not on the demo database.")
    finally:
        server.close()

    print("=" * 70 + "\nSchema verification")
    ok = db.verify_schema(settings)
    print("=" * 70 + "\nLoad Master Data, reference dimensions and the 48 periodic groups")
    ok = sl.run_load(settings, sl.DEFAULT_EXCEL, sl.DEFAULT_DATA_DIR) and ok
    print("=" * 70 + "\nData verification (every row compared with the source)")
    ok = sl.run_verify(settings, sl.DEFAULT_EXCEL, sl.DEFAULT_DATA_DIR) and ok
    print("=" * 70 + "\nProtected databases after:")
    unchanged = guard.verify()
    print("-" * 70)
    print("DEMO DATABASE SETUP:", "PASSED" if ok and unchanged else "FAILED")
    return 0 if ok and unchanged else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except db.MySQLError as e:
        print(f"MySQL ERROR: {e}")
        sys.exit(1)
