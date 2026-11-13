"""
Section 16 bonus (Live_Cache) - real MySQL test, ONLY in a dedicated scratch database
(default retail_dw_bonus_test). retail_dw, retail_dw_test and retail_dw_query_test are refused as targets and
are opened READ ONLY, only to prove (fresh snapshots) that their row counts do not change.

    py tests/integration_bonus_real.py

Fixture: first 2,000 lines of online_sales_stream.csv + periodic groups 0-1 (2,524 + 2,446 rows).
  1  (re)create the scratch database from Create-DW/create_dw.sql (name changed in memory only) after the
     user TYPES the database name; load staging; keep groups 0-1 (scratch database only)
  2  RUN A, peak, --live-cache: Live rows must stay in Live_Cache, periodic rows go to Fact_Sales directly
  3  simulated failure between copy and delete: nothing lost, nothing duplicated
  4  idempotency: cached records offered again are not inserted twice (cache or fact)
  5  RUN B, non-peak restart: cached lines are not resent; the cache is flushed with no new input; shed
     rows are recovered
  6  final source -> cache -> fact reconciliation, and the three protected databases unchanged
"""

import csv
import os
import sys
import tempfile
import time
from decimal import Decimal as D

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT, "Mesh-Join"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config as cfg  # noqa: E402
import database as db  # noqa: E402
import dw_loader as dl  # noqa: E402
import integration_dw_real as idr  # noqa: E402
import main as app  # noqa: E402  (Mesh-Join/main.py)
import meshjoin as mj  # noqa: E402
import query_reference as qr  # noqa: E402
import staging_loader as sl  # noqa: E402
from master_data import store_id_for  # noqa: E402
from run_control import RunControl  # noqa: E402

PROTECTED = ("retail_dw", "retail_dw_test", "retail_dw_query_test")
ONLINE_SAMPLE = 2000
KEEP_GROUPS = 2
SPEED, HOUR = 1500.0, 4.0
results = []


def check(name, ok, actual=""):
    results.append((name, bool(ok)))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}: {actual}")


def text(v):
    return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v


def one(conn, sql, params=None):
    conn.rollback()
    return db.fetch_one(conn, sql, params)[0]


def write(conn, sql, params=()):
    cur = conn.cursor()
    cur.execute(sql, params)
    n = cur.rowcount
    cur.close()
    conn.commit()
    return n


def ask():
    q = lambda p, d: (input(f"{p} [{d}]: ").strip() or d)  # noqa: E731
    host, port, user = q("MySQL host", "localhost"), int(q("MySQL port", "3306")), q("MySQL user name", "root")
    bonus = q("BONUS scratch database name", "retail_dw_bonus_test")
    if not bonus.endswith("_test") or bonus in PROTECTED:
        raise SystemExit(f"Refusing: {bonus!r} is protected or does not end with '_test'.")
    import getpass
    pw = getpass.getpass("MySQL password (hidden): ")
    base = {"host": host, "port": port, "user": user, "password": pw}
    return {**base, "database": bonus}, [{**base, "database": p} for p in PROTECTED]


def counts(conn):
    s = {"facts": one(conn, "SELECT COUNT(*) FROM Fact_Sales"),
         "online": one(conn, "SELECT COUNT(*) FROM Fact_Sales WHERE sales_mode = 'Online'"),
         "periodic": one(conn, "SELECT COUNT(*) FROM Fact_Sales WHERE sales_mode = 'Periodic'"),
         "cache": one(conn, "SELECT COUNT(*) FROM Live_Cache"),
         "shed": one(conn, "SELECT COUNT(*) FROM shed_table"),
         "shed_pending": one(conn, "SELECT COUNT(*) FROM shed_table WHERE recovered = 0")}
    return s


def setup(bonus):
    statements = idr.schema_statements_for(bonus["database"])        # refuses non-_test names, renames in memory only
    server = db.connect({k: v for k, v in bonus.items() if k != "database"})
    try:
        print(f"Existing objects in '{bonus['database']}':")
        db.describe_existing(server, bonus["database"])
        typed = input(f"This DROPS and recreates all project tables in '{bonus['database']}'. "
                      f"Type the database name to confirm: ").strip()
        if typed != bonus["database"]:
            raise SystemExit("Cancelled: database name not confirmed. Nothing was changed.")
        cur = server.cursor()
        for s in statements:
            cur.execute(s)
            if cur.with_rows:
                cur.fetchall()
        server.commit()
        cur.close()
    finally:
        server.close()
    conn = db.connect(bonus)
    qr.assert_scratch_database(conn, bonus["database"])
    conn.close()
    if not sl.run_load(bonus, sl.DEFAULT_EXCEL, sl.DEFAULT_DATA_DIR):
        raise SystemExit("staging load failed")
    conn = db.connect(bonus)
    qr.assert_scratch_database(conn, bonus["database"])
    removed = write(conn, "DELETE FROM periodic_sales_data WHERE release_hour >= %s", (KEEP_GROUPS,))
    kept = one(conn, "SELECT COUNT(*) FROM periodic_sales_data")
    print(f"  scratch database only: removed {removed:,} periodic rows, kept {kept:,} (groups 0-{KEEP_GROUPS - 1})")
    conn.close()
    return kept


def run(bonus, mode, sample, label, stop_when, timeout):
    control = RunControl(SPEED, SPEED, HOUR, form="both", speed_mode=mode)
    pipeline, conns = app.build_runtime(bonus, control, sample, db.connect, live_cache=True)
    for c in conns.values():
        qr.assert_scratch_database(c, bonus["database"])
    ids = {n: one(c, "SELECT CONNECTION_ID()") for n, c in conns.items()}
    check(f"{label}: three separate connections to {bonus['database']}", len(set(ids.values())) == 3, ids)
    print(f"  {pipeline.restart_summary()}")
    restart = pipeline.restart
    pipeline.start()
    end = time.time() + timeout
    while time.time() < end and not stop_when(pipeline):
        time.sleep(0.1)
    reached = stop_when(pipeline)
    status = control.status_text()
    final = pipeline.shutdown(timeout=180)
    alive = [t.name for t in (pipeline.online_thread, pipeline.periodic_thread, pipeline.meshjoin_thread) if t.is_alive()]
    app.close_all(conns)
    check(f"{label}: reached its stop point", reached)
    check(f"{label}: threads ended, connections closed, no errors",
          not alive and not any(c.is_connected() for c in conns.values()) and not pipeline.errors(),
          f"alive {alive}, errors {pipeline.errors()}")
    print("  status before quit:\n    " + status.replace("\n", "\n    "))
    print(f"  {label}: online sent {final['online_sent']:,}, skipped {final['online_skipped_loaded']:,}, "
          f"cached {final.get('cache_inserted', 0):,}, flushed {final.get('cache_flushed', 0):,} in "
          f"{final.get('cache_flush_batches', 0)} batches, periodic facts {final.get('facts_loaded', 0):,}, "
          f"shed {final.get('shed_peak', 0):,}, recovered {final.get('recovered_loaded', 0):,}")
    return pipeline, final, restart, status


def main():
    started = time.time()
    bonus, protected = ask()
    guards = [idr.read_only_connection(p) for p in protected]
    before = [idr.fresh_counts(g) for g in guards]
    for p, b in zip(protected, before):
        print(f"  protected {p['database']} (read-only): {b}")

    print("=" * 70 + f"\n1. Scratch database {bonus['database']}")
    kept = setup(bonus)
    work = db.connect(bonus)
    qr.assert_scratch_database(work, bonus["database"])
    check("1 Live_Cache created and empty", one(work, "SELECT COUNT(*) FROM Live_Cache") == 0)
    check("1 periodic groups 0-1 kept", kept == 4970, f"{kept:,}")

    sample = os.path.join(tempfile.mkdtemp(prefix="bonus_"), "online_sales_stream.csv")
    with open(app.DEFAULT_ONLINE_FILE, encoding="utf-8", newline="") as src, open(sample, "w", encoding="utf-8", newline="") as dst:
        for i, line in enumerate(src):
            if i > ONLINE_SAMPLE:
                break
            dst.write(line)
    with open(sample, encoding="utf-8", newline="") as f:
        online_rows = list(csv.DictReader(f))

    print("=" * 70 + "\n2. RUN A - peak mode, --live-cache")
    run(bonus, "peak", sample, "RUN A",
        lambda p: p.periodic_thread.groups_released >= KEEP_GROUPS and p.online_thread.end_of_file
        and p.meshjoin_thread.drained() and p.meshjoin_thread.snapshot().get("cache_pending") == ONLINE_SAMPLE, 180)
    a = counts(work)
    print(f"  after RUN A: {a}")
    check("2 all Live rows waiting in Live_Cache", a["cache"] == ONLINE_SAMPLE, a["cache"])
    check("2 no Live row in Fact_Sales before the non-peak flush", a["online"] == 0, a["online"])
    check("2 periodic rows went directly to Fact_Sales (+ shed rows = 4,970)",
          a["periodic"] > 0 and a["periodic"] + a["shed"] == 4970 and a["shed"] == a["shed_pending"], a)
    check("2 Live_Cache holds only Online / NEAR_REAL_TIME rows",
          one(work, "SELECT COUNT(*) FROM Live_Cache WHERE sales_mode <> 'Online' OR processing_mode <> 'NEAR_REAL_TIME'") == 0)

    print("=" * 70 + "\n3. Simulated failure after the copy, before the delete")

    class FailingWarehouse(dl.MySQLWarehouse):
        def _delete_ids(self, cur, ids):
            raise RuntimeError("simulated failure after the INSERT, before the DELETE")
    fconn = db.connect(bonus)
    qr.assert_scratch_database(fconn, bonus["database"])
    try:
        dl.DWLoader(FailingWarehouse(fconn, include_cache=True)).flush_cache(500)
        failed_as_expected = False
    except dl.LoadError:
        failed_as_expected = True
    fconn.close()
    f = counts(work)
    check("3 flush failure rolled back copy and delete", failed_as_expected and f == a, f)

    print("=" * 70 + "\n4. Idempotency: cached records offered again")
    cust = {r[0]: dict(zip(mj.CUSTOMER_ATTRIBUTES, r[1:])) for r in sl.rows_from_frame(
        sl.read_csv_as_text(os.path.join(PROJECT, "Data", "customer_master_data.csv")), cfg.CUSTOMER_MD_COLUMNS)}
    prod = {r[0]: dict(zip(mj.PRODUCT_ATTRIBUTES, r[1:])) for r in sl.rows_from_frame(
        sl.read_csv_as_text(os.path.join(PROJECT, "Data", "product_master_data.csv")), cfg.PRODUCT_MD_COLUMNS)}
    again = []
    for i, row in enumerate(online_rows[:5], start=1):
        rec = mj.online_record(i, row)
        rec.customer, rec.product = dict(cust[rec.customer_id]), dict(prod[rec.product_id])
        rec.customer_matches = rec.product_matches = 1
        again.append(rec)
    iconn = db.connect(bonus)
    qr.assert_scratch_database(iconn, bonus["database"])
    loader = dl.DWLoader(dl.MySQLWarehouse(iconn, include_cache=True))
    r1 = loader.load(again, target="cache")
    r2 = loader.load(again)
    iconn.close()
    check("4 same records again: 0 inserted into Live_Cache or Fact_Sales",
          r1["cache_inserted"] == 0 and r2["facts_inserted"] == 0 and r1["already_loaded"] == r2["already_loaded"] == 5
          and counts(work) == a, f"cache {r1}, fact {r2}")

    print("=" * 70 + "\n5. RUN B - non-peak restart, --live-cache")
    _, fin, restart, status_b = run(bonus, "non-peak", sample, "RUN B", lambda p: p.all_data_loaded(), 300)
    check("5 restart counted the cached lines as loaded (not resent)",
          len(restart["loaded_online_ids"]) == ONLINE_SAMPLE and fin["online_sent"] == 0
          and fin["online_skipped_loaded"] == ONLINE_SAMPLE, f"sent {fin['online_sent']}, skipped {fin['online_skipped_loaded']}")
    check("5 cache flushed with no new input, in batches of 500",
          fin.get("cache_flushed") == ONLINE_SAMPLE and fin.get("cache_flush_batches") == 4, fin.get("cache_flush_batches"))
    check("5 status distinguishes the four kinds of data",
          all(t in status_b for t in ("facts in Fact_Sales:", "Live rows waiting in Live_Cache:",
                                      "periodic rows not yet released", "still on shed disk:")))

    print("=" * 70 + "\n6. Final reconciliation")
    z = counts(work)
    print(f"  final: {z}")
    check("6 Fact_Sales = 2,000 online + 4,970 periodic = 6,970; Live_Cache empty",
          (z["facts"], z["online"], z["periodic"], z["cache"]) == (6970, 2000, 4970, 0), z)
    check("6 shed rows all recovered", z["shed"] > 0 and z["shed_pending"] == 0, z)
    check("6 no duplicate source records", one(work, "SELECT COUNT(DISTINCT source_record_id) FROM Fact_Sales") == 6970)
    check("6 every fact joins all five dimensions", one(work, """SELECT COUNT(*) FROM Fact_Sales f
        JOIN Dim_Customer c ON c.customer_key = f.customer_key JOIN Dim_Product p ON p.product_key = f.product_key
        JOIN Dim_Supplier s ON s.supplier_key = f.supplier_key JOIN Dim_Store st ON st.store_key = f.store_key
        JOIN Dim_Time t ON t.time_key = f.time_key""") == 6970)
    src = {f"ON-{i}": (r["transaction_id"], r["customer_id"], r["product_id"], int(r["quantity"]), D(r["unit_price"]),
                       r["event_time"][:13], "Online", "NEAR_REAL_TIME") for i, r in enumerate(online_rows, start=1)}
    for row in db.fetch_all(work, "SELECT staging_id, transaction_id, customer_id, product_id, quantity, unit_price, "
                                  "event_time FROM periodic_sales_data"):
        row = [text(v) for v in row]
        src[f"PE-{row[0]}"] = (row[1], row[2], row[3], int(row[4]), D(str(row[5])), row[6].strftime("%Y-%m-%d %H"),
                               "Periodic", "PERIODIC")
    wrong = 0
    for r in db.fetch_all(work, """SELECT f.source_record_id, f.transaction_id, c.customer_id, p.product_id, f.quantity,
            f.revenue, t.full_date, t.hour, f.sales_mode, f.processing_mode, st.store_id FROM Fact_Sales f
            JOIN Dim_Customer c ON c.customer_key = f.customer_key JOIN Dim_Product p ON p.product_key = f.product_key
            JOIN Dim_Store st ON st.store_key = f.store_key JOIN Dim_Time t ON t.time_key = f.time_key"""):
        r = [text(v) for v in r]
        s = src.get(r[0])
        if s is None or (r[1], r[2], r[3]) != s[:3] or r[4] != s[3] or D(str(r[5])) != D(s[3]) * s[4] \
                or f"{r[6]:%Y-%m-%d} {int(r[7]):02d}" != s[5] or (r[8], r[9]) != s[6:8] or int(r[10]) != store_id_for(s[0], s[6]):
            wrong += 1
    check("6 every fact equals its source record (ids, revenue = qty x price, hour, modes, store)",
          wrong == 0 and len(src) == 6970, f"{wrong} mismatches of {len(src):,}")
    expected_rev = sum(D(v[3]) * v[4] for v in src.values())
    actual_rev = D(str(one(work, "SELECT SUM(revenue) FROM Fact_Sales")))
    check("6 SUM(revenue) equals the source", actual_rev == expected_rev, f"{actual_rev} (source {expected_rev})")
    work.close()

    print("=" * 70 + "\n7. Protected databases unchanged (fresh read-only snapshots)")
    for g, p, b in zip(guards, protected, before):
        now = idr.fresh_counts(g)
        check(f"7 {p['database']} unchanged", now == b, now)
        g.rollback()
        g.close()
    failed = [n for n, ok in results if not ok]
    print("-" * 70)
    print(f"{len(results) - len(failed)} of {len(results)} checks passed in {time.time() - started:.0f} s")
    print("LIVE_CACHE BONUS TEST:", "FAILED: " + "; ".join(failed) if failed else "PASSED")
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except db.MySQLError as e:
        print(f"MySQL ERROR: {e}")
        sys.exit(1)
