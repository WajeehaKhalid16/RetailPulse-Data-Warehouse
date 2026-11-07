"""
Known-answer test of Queries-DW/olap_queries.sql on real MySQL, in a dedicated scratch database
(default retail_dw_query_test, must end with _test). retail_dw is opened READ ONLY and only counted.

    py tests/run_queries_known_answers.py

1. (Re)creates the scratch database with Create-DW/create_dw.sql (database name changed in memory
   only; asks YES if it already has tables).
2. Loads the fixture from tests/query_reference.py (dimensions with surrogate keys different from
   the business ids, the full Dim_Time calendar, and the fixture facts).
3. Runs every statement of olap_queries.sql (only SELECT/WITH and the Q20 view statements).
4. Compares each of Q1-Q20 with the independent Python reference, then the designed known answers.
"""

import getpass
import os
import sys
from datetime import date

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT, "Mesh-Join"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config as cfg  # noqa: E402
import database as db  # noqa: E402
import integration_dw_real as idr  # noqa: E402
import query_reference as qr  # noqa: E402
from time_dimension import DIM_TIME_COLUMNS, time_key, time_rows  # noqa: E402

SQL_FILE = os.path.join(PROJECT, "Queries-DW", "olap_queries.sql")
LABELS = [f"Q{i}" for i in range(1, 20)] + ["Q20 drop view", "Q20 create view", "Q20"]


def text(v):
    return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v


def ask():
    q = lambda p, d: (input(f"{p} [{d}]: ").strip() or d)  # noqa: E731
    host, port, user = q("MySQL host", "localhost"), int(q("MySQL port", "3306")), q("MySQL user name", "root")
    test_db = q("SCRATCH test database name", "retail_dw_query_test")
    real_db = q("Real database name (opened read-only)", "retail_dw")
    if not test_db.endswith("_test") or test_db == real_db:
        raise SystemExit("Refusing: the scratch database name must end with '_test' and differ from the real one.")
    pw = getpass.getpass("MySQL password (hidden): ")
    base = {"host": host, "port": port, "user": user, "password": pw}
    return {**base, "database": test_db}, {**base, "database": real_db}


def create_schema(test):
    statements = idr.schema_statements_for(test["database"])
    server = db.connect({k: v for k, v in test.items() if k != "database"})
    try:
        if db.describe_existing(server, test["database"]):
            if input(f"Type YES to drop and recreate the tables in '{test['database']}' (scratch database): ").strip() != "YES":
                raise SystemExit("Cancelled. Nothing was changed.")
        cur = server.cursor()
        for s in statements:
            cur.execute(s)
            if cur.with_rows:
                cur.fetchall()
        server.commit()
        cur.close()
    finally:
        server.close()


def load_fixture(conn):
    cur = conn.cursor()
    cur.executemany("INSERT INTO Dim_Store (store_key, store_id, store_name, city) VALUES (%s, %s, %s, %s)",
                    [(qr.STORE_KEY[sid], sid, name, city) for sid, (name, city) in cfg.STORES.items()])
    cur.executemany("INSERT INTO Dim_Supplier (supplier_key, supplier_id, supplier_name) VALUES (%s, %s, %s)",
                    [(qr.SUPPLIER_KEY[s], s, n) for s, n in cfg.SUPPLIERS])
    cur.executemany("INSERT INTO Dim_Customer (customer_key, customer_id, gender, age_group, occupation, city_category, "
                    "stay_in_current_city_years, marital_status) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                    [(qr.CUSTOMER_KEY[c[0]], *c) for c in qr.CUSTOMERS])
    cur.executemany("INSERT INTO Dim_Product (product_key, product_id, product_name, product_category) VALUES (%s, %s, %s, %s)",
                    [(qr.PRODUCT_KEY[p[0]], p[0], p[1], p[2]) for p in qr.PRODUCTS])
    cur.executemany(f"INSERT INTO Dim_Time ({', '.join(DIM_TIME_COLUMNS)}) VALUES ({', '.join(['%s'] * len(DIM_TIME_COLUMNS))})",
                    time_rows(date(2010, 12, 1), date(2011, 12, 9)))
    cur.executemany("INSERT INTO Fact_Sales (source_record_id, transaction_id, customer_key, product_key, supplier_key, "
                    "store_key, time_key, quantity, revenue, sales_mode, processing_mode) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    [(f["source_record_id"], f["transaction_id"], qr.CUSTOMER_KEY[f["customer_id"]],
                      qr.PRODUCT_KEY[f["product_id"]], qr.SUPPLIER_KEY[f["supplier_id"]], qr.STORE_KEY[f["store_id"]],
                      time_key(f["event_time"]), f["quantity"], f["revenue"],
                      cfg.ONLINE if f["store_id"] == 1 else cfg.PERIODIC,
                      cfg.PROCESSING_NEAR_REAL_TIME if f["store_id"] == 1 else cfg.PROCESSING_PERIODIC)
                     for f in qr.FIXTURE])
    conn.commit()
    cur.close()


def statements():
    with open(SQL_FILE, encoding="utf-8") as f:
        stmts = [s for s in db.split_sql_script(f.read()) if not s.lower().startswith("use ")]
    try:
        qr.check_script_statements(stmts)
    except ValueError as e:
        raise SystemExit(f"Refusing to run the script: {e}")
    if len(stmts) != len(LABELS):
        raise SystemExit(f"expected {len(LABELS)} statements, found {len(stmts)}")
    return stmts


def main():
    test, real = ask()
    real_conn = idr.read_only_connection(real)
    real_before = idr.fresh_counts(real_conn)
    create_schema(test)
    conn = db.connect(test)
    qr.assert_scratch_database(conn, test["database"])          # before any fixture row is written
    load_fixture(conn)
    n_facts = db.fetch_one(conn, "SELECT COUNT(*) FROM Fact_Sales")[0]
    print(f"Loaded fixture into {test['database']}: {n_facts} facts")
    results = {}
    script = statements()
    qr.assert_scratch_database(conn, test["database"])          # before any query or view statement
    for label, sql in zip(LABELS, script):
        cur = conn.cursor()
        cur.execute(sql)
        rows = [tuple(text(v) for v in r) for r in cur.fetchall()] if cur.with_rows else []
        cur.close()
        conn.commit()
        if not label.startswith("Q20 ") :
            results[label] = rows
    conn.close()

    ref = qr.reference(qr.FIXTURE)
    failed = 0
    print("\nComparison with the independent Python reference")
    for name in [f"Q{i}" for i in range(1, 21)]:
        problems = qr.compare(name, results[name], ref[name])
        print(f"  {'PASS' if not problems else 'FAIL'}  {name}: {len(results[name])} rows")
        for p in problems:
            print(f"        {p}")
        failed += bool(problems)
    print("\nKnown-answer cases")
    for ok, msg in qr.known_answer_checks(results, n_facts):
        print(f"  {'PASS' if ok else 'FAIL'}  {msg}")
        failed += not ok
    same = idr.fresh_counts(real_conn) == real_before
    print(f"  {'PASS' if same else 'FAIL'}  {real['database']} row counts unchanged")
    failed += not same
    real_conn.rollback()
    real_conn.close()
    print("-" * 70)
    print("OLAP KNOWN-ANSWER TEST:", "FAILED" if failed else "PASSED")
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except db.MySQLError as e:
        print(f"MySQL ERROR: {e}")
        sys.exit(1)
