"""
Phase 9 real-MySQL integration test of the complete program (Phases 4-8), run ONLY in the test
database (default retail_dw_test). The real retail_dw is opened READ ONLY: it is inspected before
and after, and its row counts must not change.

    py tests/integration_phase9_real.py            (sample: first 3,000 online lines + groups 0-2)
    py tests/integration_phase9_real.py 5000       (bigger online sample)

Steps
  0  inspect retail_dw (read only) and retail_dw_test
  1  reset retail_dw_test with Create-DW/create_dw.sql + staging_loader (asks YES)
  2  startup preparation exactly as main.py does it: files (never overwritten here), schema verify,
     staging load (must find everything identical -> skipped)
  3  MySQL FOR UPDATE: two connections release the same group at the same time -> exactly once
  4  test-only reduction: keep periodic groups 0-2 in the TEST database (so the run is short)
  5  RUN 1, peak, real threads + real MySQL classes, three separate connections; quit part-way
  6  simulate a crash: orphan released group, wrong shed flags in both directions
  7  RUN 2, non-peak restart: skip loaded online lines, re-offer orphans, recover shed rows
  8  final checks: every source record exactly once, revenue, five surrogate-key joins, modes,
     stores, shed history, release flags, connections closed, retail_dw unchanged
"""

import csv
import os
import sys
import tempfile
import threading
import time
from collections import Counter
from decimal import Decimal

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT, "Mesh-Join"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config as cfg  # noqa: E402
import database as db  # noqa: E402
import integration_dw_real as idr  # noqa: E402
import main as app  # noqa: E402  (Mesh-Join/main.py)
import staging_loader as sl  # noqa: E402
from master_data import store_id_for  # noqa: E402
from periodic_thread import MySQLStagingSource  # noqa: E402
from run_control import RunControl  # noqa: E402

KEEP_GROUPS = 3
SPEED = 1500.0          # transactions/second for the test runs (both modes)
HOUR = 4.0              # seconds per simulated hour for the test runs


class Result:
    def __init__(self):
        self.failed = []

    def check(self, ok, msg):
        print(f"  {'PASS' if ok else 'FAIL'}  {msg}")
        if not ok:
            self.failed.append(msg)
        return ok


def text(v):
    return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v


def one(conn, sql, params=None):
    conn.rollback()
    return db.fetch_one(conn, sql, params)[0]


def write_sql(conn, sql, params=()):
    cur = conn.cursor()
    cur.execute(sql, params)
    n = cur.rowcount
    cur.close()
    conn.commit()
    return n


def wait_for(cond, timeout, label):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.1)
    print(f"  (timed out after {timeout}s waiting for: {label})")
    return False


def make_sample(n):
    path = os.path.join(tempfile.mkdtemp(prefix="p9_"), "online_sales_stream.csv")
    with open(app.DEFAULT_ONLINE_FILE, encoding="utf-8", newline="") as src, open(path, "w", encoding="utf-8", newline="") as dst:
        for i, line in enumerate(src):
            if i > n:
                break
            dst.write(line)
    with open(path, encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    return path, rows


def run_pipeline(test, mode, sample_path, res, label, stop_when, timeout):
    control = RunControl(SPEED, SPEED, HOUR, form="both", speed_mode=mode)
    pipeline, conns = app.build_runtime(test, control, sample_path, db.connect)
    ids = {name: one(c, "SELECT CONNECTION_ID()") for name, c in conns.items()}
    res.check(len(set(ids.values())) == 3, f"{label}: three separate MySQL connections {ids}")
    print(f"  {pipeline.restart_summary()}")
    restart = pipeline.restart
    pipeline.start()
    reached = wait_for(lambda: stop_when(pipeline), timeout, label)
    before_quit = pipeline.snapshot()
    final = pipeline.shutdown(timeout=180)
    alive = [t.name for t in (pipeline.online_thread, pipeline.periodic_thread, pipeline.meshjoin_thread) if t.is_alive()]
    totals = app.MySQLShedStore(conns["loader"]).totals()
    app.close_all(conns)
    res.check(reached, f"{label}: reached its stop point")
    res.check(not alive, f"{label}: all three threads ended after quit")
    res.check(not any(c.is_connected() for c in conns.values()), f"{label}: all runtime connections closed")
    res.check(not pipeline.errors(), f"{label}: no thread errors {pipeline.errors()}")
    res.check(final["records_in_h"] == 0 and final["buffer"]["total"] == 0, f"{label}: H and stream buffer empty after quit")
    print(f"  {label}: online sent {final['online_sent']:,}, skipped {final['online_skipped_loaded']:,}, groups released "
          f"{final['groups_released']}, facts loaded {final.get('facts_loaded', 0):,}, shed {final.get('shed_peak', 0):,}, "
          f"recovered {final.get('recovered_loaded', 0):,}, shed pending {final.get('shed_pending', 0):,}, rounds {final.get('rounds', 0):,}")
    return pipeline, before_quit, final, restart, totals


def main():
    started = time.time()
    sample_n = int(sys.argv[1]) if len(sys.argv) > 1 else 3000
    test, real = idr.ask_settings()
    res = Result()

    print("=" * 70 + "\n0. Current state (read only)")
    real_conn = idr.read_only_connection(real)
    real_before = idr.fresh_counts(real_conn)
    print(f"  {real['database']}: {real_before}")
    server = db.connect({k: v for k, v in test.items() if k != "database"})
    db.describe_existing(server, test["database"])
    server.close()

    print("=" * 70 + f"\n1. Reset {test['database']} (same create_dw.sql, same staging loader)")
    if not idr.setup(test, real):
        print("SETUP NOT COMPLETED - stopping.")
        return 1

    print("=" * 70 + "\n2. Startup preparation exactly as main.py (no file is overwritten here)")
    try:
        result, outcome = app.prepare_files(sl.DEFAULT_EXCEL, app.DEFAULT_ONLINE_FILE, confirm=lambda p: "NO")
        res.check(set(outcome.values()) == {"reused"}, f"prepared files identical to Data/ -> reused {outcome}")
        app.prepare_schema(test, db.connect, confirm=lambda p: "NO")
        res.check(True, "schema complete and verified")
        conn = db.connect(test)
        before = idr.counts(conn)
        app.load_staging(conn, app.staging_sources(result))
        conn.rollback()
        after = idr.counts(conn)
        conn.close()
        res.check(after == before, f"staging/reference tables already identical -> nothing inserted ({after})")
    except Exception as e:  # noqa: BLE001
        res.check(False, f"preparation: {type(e).__name__}: {e}")
        return 1

    work = db.connect(test)
    print("=" * 70 + "\n3. FOR UPDATE: two connections release group 47 at the same moment")
    size47 = one(work, "SELECT COUNT(*) FROM periodic_sales_data WHERE release_hour = 47")
    a, b = db.connect(test), db.connect(test)
    got, gate = {}, threading.Barrier(2)

    def grab(name, conn):
        gate.wait()
        got[name] = len(MySQLStagingSource(conn).release_group(47))
    threads = [threading.Thread(target=grab, args=(n, c)) for n, c in (("a", a), ("b", b))]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    a.close()
    b.close()
    res.check(sorted(got.values()) == [0, size47], f"group 47 ({size47:,} rows) extracted once: {got}")
    res.check(one(work, "SELECT COUNT(*) FROM periodic_sales_data WHERE release_hour = 47 AND released = 1 "
                        "AND released_at IS NOT NULL") == size47, "group 47 marked released with released_at")

    print("=" * 70 + f"\n4. TEST database only: keep periodic groups 0-{KEEP_GROUPS - 1} for a short run")
    removed = write_sql(work, "DELETE FROM periodic_sales_data WHERE release_hour >= %s", (KEEP_GROUPS,))
    cols = ["staging_id", "transaction_id", "customer_id", "product_id", "quantity", "unit_price", "event_time", "release_hour"]
    staging = [dict(zip(cols, map(text, r))) for r in db.fetch_all(
        work, f"SELECT {', '.join(cols)} FROM periodic_sales_data ORDER BY staging_id")]
    group_sizes = Counter(r["release_hour"] for r in staging)
    print(f"  removed {removed:,} rows; kept {len(staging):,} rows in groups {dict(sorted(group_sizes.items()))}")
    sample_path, online_rows = make_sample(sample_n)
    print(f"  online sample: first {len(online_rows):,} data lines of online_sales_stream.csv (ON-1..ON-{len(online_rows)})")

    print("=" * 70 + "\n5. RUN 1: peak mode, quit after group 1 is released")
    p1, mid1, fin1, _, tot1 = run_pipeline(
        test, "peak", sample_path, res, "RUN 1",
        lambda p: p.periodic_thread.groups_released >= 2 and p.online_thread.end_of_file and p.meshjoin_thread.drained(),
        timeout=120)
    facts1 = one(work, "SELECT COUNT(*) FROM Fact_Sales")
    shed1 = one(work, "SELECT COUNT(*) FROM shed_table")
    res.check(shed1 > 0 and one(work, "SELECT COUNT(*) FROM shed_table WHERE shed_mode <> 'peak' OR sales_mode <> 'Periodic' "
                                      "OR processing_mode <> 'PERIODIC'") == 0,
              f"peak shedding wrote {shed1:,} periodic rows to shed_table (shed_mode peak, modes unchanged)")
    res.check(one(work, "SELECT COUNT(*) FROM shed_table WHERE recovered = 0") == shed1, "no shed row recovered in peak mode")
    res.check(one(work, "SELECT COUNT(*) FROM shed_table s JOIN Fact_Sales f ON f.source_record_id = s.source_record_id") == 0,
              "no shed row is also in Fact_Sales")
    res.check(one(work, "SELECT COUNT(*) FROM Fact_Sales WHERE source_record_id LIKE 'ON-%'") == len(online_rows),
              f"all {len(online_rows):,} online sample records loaded in run 1")
    released1 = one(work, "SELECT COUNT(DISTINCT release_hour) FROM periodic_sales_data WHERE released = 1")
    print(f"  after run 1: facts {facts1:,}, shed rows {shed1:,}, groups released {released1}")

    print("=" * 70 + "\n6. Simulate an interrupted run (TEST database)")
    orphan_n = write_sql(work, "UPDATE periodic_sales_data SET released = 1, released_at = NOW(3) "
                               "WHERE release_hour = %s AND released = 0", (KEEP_GROUPS - 1,))
    reset_target = text(db.fetch_one(work, "SELECT source_record_id FROM shed_table WHERE recovered = 0 ORDER BY shed_id LIMIT 1")[0])
    write_sql(work, "UPDATE shed_table SET recovered = 1, recovered_time = NOW(3) WHERE source_record_id = %s", (reset_target,))
    loaded_pe = text(db.fetch_one(work, "SELECT f.source_record_id FROM Fact_Sales f LEFT JOIN shed_table s "
                                        "ON s.source_record_id = f.source_record_id WHERE f.source_record_id LIKE 'PE-%%' "
                                        "AND s.shed_id IS NULL ORDER BY f.sales_key LIMIT 1")[0])
    row = next(r for r in staging if f"PE-{r['staging_id']}" == loaded_pe)
    write_sql(work, "INSERT INTO shed_table (source_record_id, transaction_id, customer_id, product_id, quantity, unit_price, "
                    "event_time, sales_mode, processing_mode, shed_time, shed_mode, recovered) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, 'Periodic', 'PERIODIC', NOW(3), 'peak', 0)",
              (loaded_pe, row["transaction_id"], row["customer_id"], row["product_id"], row["quantity"],
               row["unit_price"], row["event_time"]))
    print(f"  orphan released rows (group {KEEP_GROUPS - 1}, no fact, not shed): {orphan_n:,}")
    print(f"  shed row {reset_target} flagged recovered without a fact; shed row {loaded_pe} pending although its fact exists")

    print("=" * 70 + "\n7. RUN 2: non-peak restart until everything is loaded")
    p2, _, fin2, restart2, tot2 = run_pipeline(test, "non-peak", sample_path, res, "RUN 2", lambda p: p.all_data_loaded(), timeout=300)
    res.check(restart2["shed_marked_recovered"] == 1 and restart2["shed_reset_to_pending"] == 1,
              f"restart fixed shed flags: marked {restart2['shed_marked_recovered']}, reset {restart2['shed_reset_to_pending']}")
    res.check(len(restart2["orphan_periodic_rows"]) == orphan_n, f"restart re-offered {len(restart2['orphan_periodic_rows']):,} orphan rows")
    res.check(fin2["online_skipped_loaded"] == len(online_rows) and fin2["online_sent"] == 0,
              "restart skipped every already-loaded online line and sent none again")

    print("=" * 70 + "\n8. Final checks")
    expected = {f"ON-{i}" for i in range(1, len(online_rows) + 1)} | {f"PE-{r['staging_id']}" for r in staging}
    loaded = [text(r[0]) for r in db.fetch_all(work, "SELECT source_record_id FROM Fact_Sales")]
    res.check(len(loaded) == len(set(loaded)), f"no duplicate facts ({len(loaded):,} rows)")
    res.check(set(loaded) == expected, f"every source record loaded exactly once: {len(expected):,} expected, "
                                       f"missing {len(expected - set(loaded))}, extra {len(set(loaded) - expected)}")
    res.check(one(work, """SELECT COUNT(*) FROM Fact_Sales f JOIN Dim_Customer c ON c.customer_key = f.customer_key
                           JOIN Dim_Product p ON p.product_key = f.product_key JOIN Dim_Supplier s ON s.supplier_key = f.supplier_key
                           JOIN Dim_Store st ON st.store_key = f.store_key JOIN Dim_Time t ON t.time_key = f.time_key""") == len(loaded),
              "every fact joins all five dimensions by surrogate key")
    src = {f"ON-{i}": (r["transaction_id"], r["customer_id"], r["product_id"], int(r["quantity"]), Decimal(r["unit_price"]),
                       r["event_time"][:13].replace("-", "").replace(" ", ""), "Online", "NEAR_REAL_TIME")
           for i, r in enumerate(online_rows, 1)}
    src.update({f"PE-{r['staging_id']}": (r["transaction_id"], r["customer_id"], r["product_id"], int(r["quantity"]),
                                          Decimal(str(r["unit_price"])), r["event_time"].strftime("%Y%m%d%H"), "Periodic", "PERIODIC")
                for r in staging})
    wrong = Counter()
    for r in db.fetch_all(work, """SELECT f.source_record_id, f.transaction_id, c.customer_id, p.product_id, f.quantity, f.revenue,
                                          f.time_key, f.sales_mode, f.processing_mode, st.store_id
                                   FROM Fact_Sales f JOIN Dim_Customer c ON c.customer_key = f.customer_key
                                   JOIN Dim_Product p ON p.product_key = f.product_key
                                   JOIN Dim_Store st ON st.store_key = f.store_key"""):
        r = [text(v) for v in r]
        tid, cid, pid, qty, price, hour, smode, pmode = src[r[0]]
        if (r[1], r[2], r[3]) != (tid, cid, pid):
            wrong["ids"] += 1
        if r[4] != qty or r[5] != Decimal(qty) * price:
            wrong["revenue"] += 1
        if str(r[6]) != hour:
            wrong["time_key"] += 1
        if (r[7], r[8]) != (smode, pmode):
            wrong["modes"] += 1
        if r[9] != store_id_for(tid, smode):
            wrong["store"] += 1
    res.check(not wrong, f"per fact: ids, revenue = quantity x price, date-hour time_key, sales/processing mode, store ({dict(wrong)} wrong)")
    expected_rev = sum(Decimal(v[3]) * v[4] for v in src.values())
    db_rev = one(work, "SELECT SUM(revenue) FROM Fact_Sales")
    res.check(db_rev == expected_rev, f"SUM(revenue) {db_rev} = source {expected_rev}")
    shed_all = one(work, "SELECT COUNT(*) FROM shed_table")
    res.check(one(work, "SELECT COUNT(*) FROM shed_table WHERE recovered = 1 AND recovered_time IS NOT NULL") == shed_all,
              f"all {shed_all:,} shed rows recovered (history kept, none deleted)")
    res.check(one(work, "SELECT COUNT(*) FROM shed_table s LEFT JOIN Fact_Sales f ON f.source_record_id = s.source_record_id "
                        "WHERE f.sales_key IS NULL") == 0, "every shed row has its fact")
    res.check(one(work, "SELECT COUNT(*) FROM periodic_sales_data WHERE released = 0") == 0, "all kept groups released exactly once")
    res.check(not os.path.exists(os.path.join(PROJECT, "logs", "unmatched_records.csv")) or
              os.path.getsize(os.path.join(PROJECT, "logs", "unmatched_records.csv")) == 0, "no unmatched records logged")
    res.check(idr.fresh_counts(real_conn) == real_before, f"{real['database']} row counts unchanged")
    print(f"  shed totals run 1: {tot1} | run 2: {tot2}")
    work.close()
    real_conn.rollback()
    real_conn.close()

    print("-" * 70)
    print(f"facts {len(loaded):,} (online {len(online_rows):,} + periodic {len(staging):,}) | shed {shed_all:,} | "
          f"duration {time.time() - started:.0f} s")
    print("PHASE 9 REAL-MYSQL INTEGRATION TEST:", "FAILED" if res.failed else "PASSED")
    return 1 if res.failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (db.MySQLError, RuntimeError) as e:
        print(f"ERROR: {e}")
        sys.exit(1)
