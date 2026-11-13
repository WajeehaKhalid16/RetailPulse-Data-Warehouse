"""
READ-ONLY final verification of a completed full run.

    py tests/verify_final_run.py

Opens the run database (default retail_dw_test) and the main database (retail_dw) in READ ONLY
sessions: MySQL rejects any write from these connections. Nothing is created, changed or deleted.
Every fact is reconciled against its source: the online file (ON-<line>) and the staging table
(PE-<staging_id>), field by field.
"""

import csv
import os
import sys
from decimal import Decimal as D

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT, "Mesh-Join"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import database as db  # noqa: E402
import integration_dw_real as idr  # noqa: E402
from master_data import store_id_for  # noqa: E402

ONLINE_FILE = os.path.join(PROJECT, "Data", "online_sales_stream.csv")
EXPECTED = {"facts": 397884, "online": 278740, "periodic": 119144, "revenue": D("8911407.904"),
            "online_revenue": D("6075186.073"), "periodic_revenue": D("2836221.831"), "customers": 4338,
            "products": 3665, "suppliers": 5, "stores": 5, "time_rows": 8976, "shed": 70413}
MAIN_RECORDED = {"facts": 13124, "online": 11125, "periodic": 1999, "shed": 2971, "shed_pending": 2971,
                 "released": 4970, "staging": 119144}

results = []


def check(name, ok, actual):
    results.append((name, bool(ok)))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}: {actual}")


def text(v):
    return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v


def q(conn, sql):
    return db.fetch_one(conn, sql)[0]


def verify_run_db(c, name):
    print(f"\n=== {name} (read-only) ===")
    facts = q(c, "SELECT COUNT(*) FROM Fact_Sales")
    check("1 total Fact_Sales", facts == EXPECTED["facts"], f"{facts:,} (expected {EXPECTED['facts']:,})")
    modes = {(text(a), text(b)): n for a, b, n in db.fetch_all(
        c, "SELECT sales_mode, processing_mode, COUNT(*) FROM Fact_Sales GROUP BY sales_mode, processing_mode")}
    check("2 online facts (Online / NEAR_REAL_TIME)", modes.get(("Online", "NEAR_REAL_TIME")) == EXPECTED["online"], modes)
    check("3 periodic facts (Periodic / PERIODIC)", modes.get(("Periodic", "PERIODIC")) == EXPECTED["periodic"]
          and len(modes) == 2, modes)
    distinct = q(c, "SELECT COUNT(DISTINCT source_record_id) FROM Fact_Sales")
    check("4 distinct source_record_id", distinct == facts == EXPECTED["facts"], f"{distinct:,}")
    rev = {text(m): D(str(v)) for m, v in db.fetch_all(c, "SELECT sales_mode, SUM(revenue) FROM Fact_Sales GROUP BY sales_mode")}
    total = D(str(q(c, "SELECT SUM(revenue) FROM Fact_Sales")))
    check("5 total revenue", total == EXPECTED["revenue"], f"{total} (expected {EXPECTED['revenue']})")
    check("5 online revenue", rev.get("Online") == EXPECTED["online_revenue"], f"{rev.get('Online')} (expected {EXPECTED['online_revenue']})")
    check("5 periodic revenue", rev.get("Periodic") == EXPECTED["periodic_revenue"], f"{rev.get('Periodic')} (expected {EXPECTED['periodic_revenue']})")
    dims = {t: q(c, f"SELECT COUNT(*) FROM {t}") for t in ("Dim_Customer", "Dim_Product", "Dim_Supplier", "Dim_Store", "Dim_Time")}
    check("6 Dim_Customer / Dim_Product", dims["Dim_Customer"] == EXPECTED["customers"] and dims["Dim_Product"] == EXPECTED["products"], dims)
    check("6 Dim_Supplier / Dim_Store / Dim_Time", (dims["Dim_Supplier"], dims["Dim_Store"], dims["Dim_Time"]) ==
          (EXPECTED["suppliers"], EXPECTED["stores"], EXPECTED["time_rows"]), dims)
    joined = q(c, """SELECT COUNT(*) FROM Fact_Sales f JOIN Dim_Customer c ON c.customer_key = f.customer_key
                     JOIN Dim_Product p ON p.product_key = f.product_key JOIN Dim_Supplier s ON s.supplier_key = f.supplier_key
                     JOIN Dim_Store st ON st.store_key = f.store_key JOIN Dim_Time t ON t.time_key = f.time_key""")
    check("7 every fact joins all five dimensions", joined == facts, f"{joined:,} of {facts:,}")
    unmatched_log = os.path.join(PROJECT, "logs", "unmatched_records.csv")
    log_rows = 0
    if os.path.exists(unmatched_log):
        with open(unmatched_log, encoding="utf-8") as f:
            log_rows = max(0, sum(1 for _ in f) - 1)
    check("8 no unmatched records logged", log_rows == 0, f"{log_rows} rows in logs/unmatched_records.csv"
          f"{'' if os.path.exists(unmatched_log) else ' (file not present)'}")
    staging = q(c, "SELECT COUNT(*) FROM periodic_sales_data")
    released = q(c, "SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1 AND released_at IS NOT NULL")
    check("9 periodic staging rows released", staging == released == EXPECTED["periodic"], f"{released:,} of {staging:,}")
    groups = q(c, "SELECT COUNT(DISTINCT release_hour) FROM periodic_sales_data WHERE released = 1")
    open_groups = q(c, "SELECT COUNT(DISTINCT release_hour) FROM periodic_sales_data WHERE released = 0")
    check("10 all 48 periodic groups released", groups == 48 and open_groups == 0, f"{groups} released, {open_groups} unreleased")
    shed = dict(zip(("total", "recovered", "pending", "peak", "with_time", "not_periodic"), db.fetch_one(c, """
        SELECT COUNT(*), COALESCE(SUM(recovered = 1), 0), COALESCE(SUM(recovered = 0), 0),
               COALESCE(SUM(shed_mode = 'peak'), 0), COALESCE(SUM(recovered_time IS NOT NULL), 0),
               COALESCE(SUM(sales_mode <> 'Periodic' OR processing_mode <> 'PERIODIC'), 0) FROM shed_table""")))
    shed = {k: int(v) for k, v in shed.items()}
    check("11 shed rows / recovered / pending", (shed["total"], shed["recovered"], shed["pending"]) ==
          (EXPECTED["shed"], EXPECTED["shed"], 0), shed)
    check("11 shed rows all peak, periodic only, recovery time set", shed["peak"] == shed["total"] == shed["with_time"]
          and shed["not_periodic"] == 0, shed)
    no_fact = q(c, "SELECT COUNT(*) FROM shed_table s LEFT JOIN Fact_Sales f ON f.source_record_id = s.source_record_id "
                   "WHERE f.sales_key IS NULL")
    check("12 every recovered shed row has its fact", no_fact == 0, f"{no_fact} shed rows without a fact")
    pe_missing = q(c, "SELECT COUNT(*) FROM periodic_sales_data p LEFT JOIN Fact_Sales f "
                      "ON f.source_record_id = CONCAT('PE-', p.staging_id) WHERE f.sales_key IS NULL")
    check("13 no periodic source record missing", pe_missing == 0, f"{pe_missing} staging rows without a fact")
    on_span = db.fetch_one(c, "SELECT COUNT(*), COUNT(DISTINCT source_record_id), MIN(CAST(SUBSTRING(source_record_id, 4) AS UNSIGNED)), "
                              "MAX(CAST(SUBSTRING(source_record_id, 4) AS UNSIGNED)) FROM Fact_Sales WHERE source_record_id LIKE 'ON-%'")
    check("13 online ids ON-1 .. ON-278740, each once", tuple(int(v) for v in on_span) == (278740, 278740, 1, 278740), on_span)

    print("  reconciling every fact with its source record (field by field) ...")
    with open(ONLINE_FILE, encoding="utf-8", newline="") as f:
        src = {f"ON-{i}": (r["transaction_id"], r["customer_id"], r["product_id"], int(r["quantity"]),
                           D(r["unit_price"]), r["event_time"][:13], "Online", "NEAR_REAL_TIME")
               for i, r in enumerate(csv.DictReader(f), start=1)}
    for row in db.fetch_all(c, "SELECT staging_id, transaction_id, customer_id, product_id, quantity, unit_price, event_time "
                               "FROM periodic_sales_data"):
        row = [text(v) for v in row]
        src[f"PE-{row[0]}"] = (row[1], row[2], row[3], int(row[4]), D(str(row[5])),
                               row[6].strftime("%Y-%m-%d %H"), "Periodic", "PERIODIC")
    wrong, seen = {}, 0
    for r in db.fetch_all(c, """SELECT f.source_record_id, f.transaction_id, cu.customer_id, p.product_id, f.quantity,
                                       f.revenue, t.full_date, t.hour, f.sales_mode, f.processing_mode, st.store_id
                                FROM Fact_Sales f JOIN Dim_Customer cu ON cu.customer_key = f.customer_key
                                JOIN Dim_Product p ON p.product_key = f.product_key
                                JOIN Dim_Store st ON st.store_key = f.store_key
                                JOIN Dim_Time t ON t.time_key = f.time_key"""):
        r = [text(v) for v in r]
        seen += 1
        s = src.get(r[0])
        if s is None:
            wrong["unknown source id"] = wrong.get("unknown source id", 0) + 1
            continue
        tid, cid, pid, qty, price, hour, smode, pmode = s
        for label, ok in (("ids", (r[1], r[2], r[3]) == (tid, cid, pid)),
                          ("quantity/revenue", r[4] == qty and D(str(r[5])) == D(qty) * price),
                          ("date-hour", f"{r[6]:%Y-%m-%d} {int(r[7]):02d}" == hour),
                          ("modes", (r[8], r[9]) == (smode, pmode)),
                          ("store", int(r[10]) == store_id_for(tid, smode))):
            if not ok:
                wrong[label] = wrong.get(label, 0) + 1
    check("14 every fact equals its source (ids, quantity, revenue = qty x price, hour, modes, store)",
          not wrong and seen == len(src) == EXPECTED["facts"], f"{seen:,} facts vs {len(src):,} source records; mismatches {wrong or 0}")


def verify_main_db(c, name):
    print(f"\n=== {name}: unchanged since the recorded state (read-only, fresh snapshot) ===")
    c.rollback()
    now = {"facts": q(c, "SELECT COUNT(*) FROM Fact_Sales"),
           "online": q(c, "SELECT COUNT(*) FROM Fact_Sales WHERE sales_mode = 'Online' AND processing_mode = 'NEAR_REAL_TIME'"),
           "periodic": q(c, "SELECT COUNT(*) FROM Fact_Sales WHERE sales_mode = 'Periodic' AND processing_mode = 'PERIODIC'"),
           "shed": q(c, "SELECT COUNT(*) FROM shed_table"),
           "shed_pending": q(c, "SELECT COUNT(*) FROM shed_table WHERE recovered = 0"),
           "released": q(c, "SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1"),
           "staging": q(c, "SELECT COUNT(*) FROM periodic_sales_data")}
    check("15 main database equals its recorded state", now == MAIN_RECORDED, f"now {now}; recorded {MAIN_RECORDED}")


def main():
    run_settings, main_settings = idr.ask_settings()
    run = idr.read_only_connection(run_settings)
    main_db = idr.read_only_connection(main_settings)
    try:
        for conn, s in ((run, run_settings), (main_db, main_settings)):
            mode = q(conn, "SELECT @@session.transaction_read_only")
            check(f"0 {s['database']} opened read-only", int(mode) == 1, f"transaction_read_only = {mode}")
        verify_run_db(run, run_settings["database"])
        verify_main_db(main_db, main_settings["database"])
    finally:
        for conn in (run, main_db):
            conn.rollback()
            conn.close()
    failed = [n for n, ok in results if not ok]
    print("-" * 70)
    print(f"{len(results) - len(failed)} of {len(results)} checks passed")
    print("FINAL RUN VERIFICATION:", "FAILED: " + "; ".join(failed) if failed else "PASSED")
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except db.MySQLError as e:
        print(f"MySQL ERROR: {e}")
        sys.exit(1)
