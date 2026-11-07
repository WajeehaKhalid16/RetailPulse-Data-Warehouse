"""
Real-MySQL integration test for MESHJOIN + DW loader, run ONLY in a separate test database
(default retail_dw_test). The real retail_dw database is opened in a READ ONLY session (MySQL refuses any write
from it) and its row counts are compared before/after in fresh snapshots (fresh_counts).

Not collected by pytest (needs the password at run time). Run from the project folder:

    py tests/integration_dw_real.py setup   -> (re)create retail_dw_test with Create-DW/create_dw.sql
                                               (database name changed in memory only) and load its
                                               staging data with staging_loader.py
    py tests/integration_dw_real.py run     -> 5,000 online records + periodic group 0 through
                                               MESHJOIN and the loader, then check everything

`run` needs a freshly set-up test database (run `setup` again to repeat the test).
"""

import getpass
import os
import re
import sys
import tempfile
import time
from collections import Counter
from decimal import Decimal

import pandas as pd

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT, "Mesh-Join"))
import config as cfg  # noqa: E402
import database as db  # noqa: E402
import dw_loader as dl  # noqa: E402
import meshjoin as mj  # noqa: E402
import staging_loader as sl  # noqa: E402
from master_data import store_id_for  # noqa: E402
from stream_buffer import ONLINE_LANE, PERIODIC_LANE, StreamBuffer  # noqa: E402

DATA = os.path.join(PROJECT, "Data")
SCRIPT = os.path.join(PROJECT, "Create-DW", "create_dw.sql")
ALL_TABLES = ["Dim_Customer", "Dim_Product", "Dim_Supplier", "Dim_Store", "Dim_Time", "Fact_Sales",
              "customer_master_data", "product_master_data", "periodic_sales_data", "shed_table"]
SAMPLE = 5000


# ------------------------------------------------------------------ settings and safety
def ask_settings():
    host = db.ask("MySQL host", db.DEFAULT_HOST)
    port = int(db.ask("MySQL port", str(db.DEFAULT_PORT)))
    user = db.ask("MySQL user name", "root")
    test_db = db.ask("TEST database name", "retail_dw_test")
    real_db = db.ask("Real database name (opened read-only)", db.DEFAULT_DATABASE)
    if not test_db.endswith("_test") or test_db == real_db:
        raise SystemExit(f"Refusing: the test database name must end with '_test' and differ from {real_db!r}.")
    password = getpass.getpass("MySQL password (hidden): ")
    base = {"host": host, "port": port, "user": user, "password": password}
    return {**base, "database": test_db}, {**base, "database": real_db}


def schema_statements_for(test_db, script_path=SCRIPT):
    """create_dw.sql statements with ONLY the database name changed (in memory; the file is untouched)."""
    if not test_db.endswith("_test") or test_db == db.DEFAULT_DATABASE:
        raise SystemExit(f"Refusing: {test_db!r} is not a test database name (must end with '_test').")
    with open(script_path, encoding="utf-8") as f:
        statements = db.split_sql_script(f.read())
    out = []
    for s in statements:
        if s.upper().startswith("CREATE DATABASE") or s.upper().startswith("USE "):
            s = re.sub(r"\bretail_dw\b", test_db, s, count=1)
        if re.search(r"\bretail_dw\b", s):
            raise SystemExit(f"Refusing: a statement still names retail_dw: {s[:80]}")
        out.append(s)
    targets = [s.split()[1] for s in out if s.upper().startswith("USE ")]
    if targets != [test_db]:
        raise SystemExit(f"Refusing: script would USE {targets}, expected [{test_db!r}]")
    return out


def counts(conn):
    return {t: db.fetch_one(conn, f"SELECT COUNT(*) FROM `{t}`")[0] for t in ALL_TABLES}


def fresh_counts(conn):
    """
    Row counts read in a NEW snapshot. InnoDB's default REPEATABLE READ keeps one snapshot for the
    whole transaction, so two counts inside the same open transaction always agree. Ending the
    connection's read transaction first (rollback - it has nothing to undo) makes the counts current.
    Use it for every "real database unchanged" comparison, before AND after.
    """
    conn.rollback()
    return counts(conn)


def read_only_connection(settings):
    conn = db.connect(settings)
    cur = conn.cursor()
    cur.execute("SET SESSION TRANSACTION READ ONLY")
    cur.close()
    return conn


# ------------------------------------------------------------------ setup
def setup(test_settings, real_settings):
    statements = schema_statements_for(test_settings["database"])
    real = read_only_connection(real_settings)
    real_before = fresh_counts(real)
    server = db.connect({k: v for k, v in test_settings.items() if k != "database"})
    try:
        print(f"Existing objects in '{test_settings['database']}':")
        if db.describe_existing(server, test_settings["database"]):
            if input(f"Type YES to drop and recreate the project tables in '{test_settings['database']}' "
                     f"(the real '{real_settings['database']}' is not touched): ").strip() != "YES":
                print("Cancelled. Nothing was changed.")
                return False
        cur = server.cursor()
        for i, s in enumerate(statements, 1):
            cur.execute(s)
            if cur.with_rows:
                cur.fetchall()
            print(f"  [{i:02d}/{len(statements)}] OK  {' '.join(s.split())[:80]}")
        server.commit()
        cur.close()
    finally:
        server.close()
    if not db.verify_schema(test_settings):
        return False
    if not sl.run_load(test_settings, sl.DEFAULT_EXCEL, sl.DEFAULT_DATA_DIR):
        return False
    same = fresh_counts(real) == real_before
    print(f"Real database '{real_settings['database']}' row counts unchanged: {'YES' if same else 'NO'}")
    real.close()
    print("SETUP: COMPLETED. Next: py tests/integration_dw_real.py run")
    return same


# ------------------------------------------------------------------ run
class Result:
    def __init__(self):
        self.failed = []

    def check(self, ok, msg):
        print(f"  {'PASS' if ok else 'FAIL'}  {msg}")
        if not ok:
            self.failed.append(msg)


def enriched_copy(rec, cust_ref, prod_ref):
    """For the release-guard check only: a record with enrichment filled from the reference CSVs."""
    rec.customer = dict(cust_ref[rec.customer_id])
    rec.product = dict(prod_ref[rec.product_id])
    rec.customer_matches = rec.product_matches = 1
    return rec


def run(test_settings, real_settings):
    started = time.perf_counter()
    res = Result()
    real = read_only_connection(real_settings)
    real_before = fresh_counts(real)
    loader_conn = db.connect(test_settings)
    reader_conn = db.connect(test_settings)      # separate connection for Master Data partition reads
    q = lambda sql, p=None: db.fetch_one(loader_conn, sql, p)[0]  # noqa: E731
    try:
        print(f"0. Test database '{test_settings['database']}' state")
        start = counts(loader_conn)
        fresh = (start["Fact_Sales"] == 0 and start["Dim_Customer"] == 0 and start["Dim_Product"] == 0
                 and start["customer_master_data"] == 4338 and start["product_master_data"] == 3665
                 and q("SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1") == 0)
        res.check(fresh, f"freshly set up: {start}")
        if not fresh:
            print("Run  py tests/integration_dw_real.py setup  first.")
            return False

        cust_csv = pd.read_csv(os.path.join(DATA, "customer_master_data.csv"), dtype=str, keep_default_na=False)
        prod_csv = pd.read_csv(os.path.join(DATA, "product_master_data.csv"), dtype=str, keep_default_na=False)
        cust_ref = {r[0]: dict(zip(mj.CUSTOMER_ATTRIBUTES, r[1:])) for r in cust_csv.itertuples(index=False)}
        prod_ref = {r[0]: dict(zip(mj.PRODUCT_ATTRIBUTES, r[1:])) for r in prod_csv.itertuples(index=False)}

        print("1. Sources")
        online_rows = pd.read_csv(os.path.join(DATA, "online_sales_stream.csv"), dtype=str,
                                  keep_default_na=False, nrows=SAMPLE).to_dict("records")
        online = [mj.online_record(i, row) for i, row in enumerate(online_rows, start=1)]
        cur = loader_conn.cursor()                # simulate PeriodicThread releasing group 0 (TEST db only)
        cur.execute("UPDATE periodic_sales_data SET released = 1, released_at = NOW(3) "
                    "WHERE release_hour = 0 AND released = 0")
        released_n = cur.rowcount
        cur.close()
        loader_conn.commit()
        cols = ["staging_id", "transaction_id", "customer_id", "product_id", "quantity", "unit_price", "event_time"]
        group0 = [dict(zip(cols, r)) for r in db.fetch_all(
            loader_conn, f"SELECT {', '.join(cols)} FROM periodic_sales_data WHERE release_hour = 0 ORDER BY staging_id")]
        group0 = [{k: (v.decode() if isinstance(v, (bytes, bytearray)) else v) for k, v in r.items()} for r in group0]
        periodic = [mj.periodic_record(r) for r in group0]
        print(f"  online sample {len(online):,} | periodic group 0 released: {released_n:,} rows")
        res.check(released_n == len(periodic) > 0, "group 0 released and read back completely")

        unmatched_log = os.path.join(tempfile.mkdtemp(prefix="dw_it_"), "unmatched_records.csv")
        loader = dl.DWLoader(dl.MySQLWarehouse(loader_conn), unmatched_log=unmatched_log)

        print("2. Release guard: a record from an unreleased group is refused")
        later = db.fetch_all(loader_conn, f"SELECT {', '.join(cols)} FROM periodic_sales_data "
                                          "WHERE release_hour = 1 ORDER BY staging_id LIMIT 1")[0]
        later = mj.periodic_record({k: (v.decode() if isinstance(v, (bytes, bytearray)) else v)
                                    for k, v in zip(cols, later)})
        try:
            loader.load([enriched_copy(later, cust_ref, prod_ref)])
            refused = False
        except dl.LoadError as e:
            refused = "not yet released" in str(e)
        res.check(refused and q("SELECT COUNT(*) FROM Fact_Sales") == 0
                  and q("SELECT COUNT(*) FROM Dim_Customer") == 0, "refused, nothing written")

        print("3. MESHJOIN (real partition reader, page 500) -> loader, batch per iteration")
        buf = StreamBuffer()
        join = mj.MeshJoin(buf, mj.MySQLPartitionReader(reader_conn, "customer_master_data", cfg.CUSTOMER_MD_COLUMNS),
                           mj.MySQLPartitionReader(reader_conn, "product_master_data", cfg.PRODUCT_MD_COLUMNS))
        pending = [(r, ONLINE_LANE) for r in online] + [(r, PERIODIC_LANE) for r in periodic]
        loaded_records, batches = [], 0
        while True:
            while pending and buf.put(pending[0][0], pending[0][1]):
                pending.pop(0)
            if join.step() is None:
                break
            done = join.take_completed()
            if done:
                loader.load(done)
                loaded_records.extend(done)
                batches += 1
            if join.unmatched:
                loader.log_unmatched(list(join.unmatched))
                join.unmatched.clear()
        n_on, n_pe = len(online), len(periodic)
        res.check(not pending and len(loaded_records) == n_on + n_pe,
                  f"{len(loaded_records):,} records loaded in {batches} batches ({join.round_no} MESHJOIN rounds)")
        res.check(loader.totals["unmatched_logged"] == 0 and not os.path.exists(unmatched_log),
                  "unmatched records: 0")

        print("4. Fact_Sales contents")
        res.check(q("SELECT COUNT(*) FROM Fact_Sales") == n_on + n_pe, f"fact rows = {n_on:,} online + {n_pe:,} periodic")
        mode_counts = dict(db.fetch_all(loader_conn, "SELECT CONCAT(sales_mode, '/', processing_mode), COUNT(*) "
                                                     "FROM Fact_Sales GROUP BY 1"))
        res.check(mode_counts == {"Online/NEAR_REAL_TIME": n_on, "Periodic/PERIODIC": n_pe}, f"modes {mode_counts}")
        joined = q("""SELECT COUNT(*) FROM Fact_Sales f
                      JOIN Dim_Customer c ON c.customer_key = f.customer_key
                      JOIN Dim_Product p ON p.product_key = f.product_key
                      JOIN Dim_Supplier s ON s.supplier_key = f.supplier_key
                      JOIN Dim_Store st ON st.store_key = f.store_key
                      JOIN Dim_Time t ON t.time_key = f.time_key""")
        res.check(joined == n_on + n_pe, "every fact joins all five dimensions on surrogate keys")

        source = {r.source_record_id: r for r in online + periodic}
        actual = db.fetch_all(loader_conn, """
            SELECT f.source_record_id, f.transaction_id, c.customer_id, p.product_id, s.supplier_id, st.store_id,
                   f.time_key, f.quantity, f.revenue, f.sales_mode, f.processing_mode
            FROM Fact_Sales f
            JOIN Dim_Customer c ON c.customer_key = f.customer_key
            JOIN Dim_Product p ON p.product_key = f.product_key
            JOIN Dim_Supplier s ON s.supplier_key = f.supplier_key
            JOIN Dim_Store st ON st.store_key = f.store_key""")
        wrong = 0
        for row in actual:
            row = tuple(v.decode() if isinstance(v, (bytes, bytearray)) else v for v in row)
            r = source[row[0]]
            t = r.event_time.strftime("%Y%m%d%H")
            expected = (r.source_record_id, r.transaction_id, r.customer_id, r.product_id,
                        prod_ref[r.product_id]["supplier_id"], store_id_for(r.transaction_id, r.sales_mode),
                        int(t), r.quantity, Decimal(r.quantity) * r.unit_price, r.sales_mode, r.processing_mode)
            if row != expected:
                wrong += 1
        res.check(wrong == 0 and len(actual) == len(source),
                  f"each fact resolves back to its own customer, product, supplier, store, hour, quantity, "
                  f"revenue and modes ({wrong} wrong)")
        src_revenue = sum(Decimal(r.quantity) * r.unit_price for r in source.values())
        db_revenue = q("SELECT SUM(revenue) FROM Fact_Sales")
        res.check(db_revenue == src_revenue, f"SUM(revenue) {db_revenue} = source {src_revenue}")
        dup_db = int(q("""SELECT COALESCE(SUM(n - 1), 0) FROM (SELECT COUNT(*) n FROM Fact_Sales
                          GROUP BY transaction_id, customer_key, product_key, quantity, revenue, time_key
                          HAVING COUNT(*) > 1) d"""))
        items = Counter((r.transaction_id, r.customer_id, r.product_id, r.quantity, r.unit_price,
                         r.event_time.strftime("%Y%m%d%H")) for r in source.values())
        dup_src = sum(n - 1 for n in items.values() if n > 1)
        res.check(dup_db == dup_src, f"identical-looking line items kept as separate facts: {dup_db} = {dup_src}")
        not_released = q("""SELECT COUNT(*) FROM Fact_Sales f JOIN periodic_sales_data p
                            ON f.source_record_id LIKE 'PE-%' AND CAST(SUBSTRING(f.source_record_id, 4) AS UNSIGNED) = p.staging_id
                            WHERE p.released <> 1""")
        res.check(not_released == 0, "every periodic fact comes from a released staging row")
        stores_used = dict(db.fetch_all(loader_conn, """SELECT st.store_id, COUNT(*) FROM Fact_Sales f
                                                         JOIN Dim_Store st ON st.store_key = f.store_key GROUP BY st.store_id"""))
        print(f"  facts per store_id: {stores_used}")

        print("5. Dimensions")
        dim_c = {(r[0].decode() if isinstance(r[0], (bytes, bytearray)) else r[0]): tuple(r[1:])
                 for r in db.fetch_all(loader_conn, f"SELECT customer_id, {', '.join(mj.CUSTOMER_ATTRIBUTES)} FROM Dim_Customer")}
        dim_p = {(r[0].decode() if isinstance(r[0], (bytes, bytearray)) else r[0]): tuple(r[1:])
                 for r in db.fetch_all(loader_conn, "SELECT product_id, product_name, product_category FROM Dim_Product")}
        res.check(set(dim_c) == {r.customer_id for r in source.values()}, f"Dim_Customer: {len(dim_c):,} rows = distinct customers")
        res.check(all(dim_c[c] == tuple(cust_ref[c][a] for a in mj.CUSTOMER_ATTRIBUTES) for c in dim_c),
                  "Dim_Customer attributes = customer Master Data")
        res.check(set(dim_p) == {r.product_id for r in source.values()}, f"Dim_Product: {len(dim_p):,} rows = distinct products (exact case)")
        res.check(all(dim_p[p] == (prod_ref[p]["product_name"], prod_ref[p]["product_category"]) for p in dim_p),
                  "Dim_Product name and category = product Master Data")
        res.check(q("SELECT COUNT(*) FROM Dim_Supplier") == 5 and q("SELECT COUNT(*) FROM Dim_Store") == 5
                  and q("SELECT COUNT(*) FROM Dim_Time") == 8976, "Dim_Supplier 5, Dim_Store 5, Dim_Time 8,976 (no extra rows)")

        print("6. Loading the same records again")
        before = q("SELECT COUNT(*) FROM Fact_Sales")
        again = loader.load(loaded_records)
        fresh_loader = dl.DWLoader(dl.MySQLWarehouse(loader_conn), unmatched_log=unmatched_log)
        again2 = fresh_loader.load(loaded_records)               # empty cache: database check only
        res.check(again["facts_inserted"] == 0 and again2["facts_inserted"] == 0
                  and again2["already_loaded"] == len(loaded_records) and q("SELECT COUNT(*) FROM Fact_Sales") == before,
                  f"0 new rows; {again2['already_loaded']:,} reported as already loaded")

        print("7. Real database untouched")
        res.check(fresh_counts(real) == real_before, f"'{real_settings['database']}' row counts unchanged: {real_before}")
    finally:
        loader_conn.close()
        reader_conn.close()
        real.rollback()
        real.close()

    print("-" * 70)
    print(f"online {n_on:,} + periodic {n_pe:,} records | facts {n_on + n_pe:,} | dimension rows inserted "
          f"{loader.totals['dimension_rows_inserted']} | duration {time.perf_counter() - started:.1f} s")
    print("DW LOADER INTEGRATION TEST:", "FAILED" if res.failed else "PASSED")
    return not res.failed


if __name__ == "__main__":
    action = sys.argv[1] if len(sys.argv) > 1 else ""
    if action not in ("setup", "run"):
        print(__doc__)
        sys.exit(1)
    try:
        t, r = ask_settings()
        ok = setup(t, r) if action == "setup" else run(t, r)
    except (db.MySQLError, RuntimeError, dl.LoadError) as e:
        print(f"ERROR: {e}")
        ok = False
    sys.exit(0 if ok else 1)
