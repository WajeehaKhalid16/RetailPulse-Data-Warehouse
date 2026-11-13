"""Read-only SQL for the dashboard pages. Every value comes from the connected database."""

import os

STAR = ["Fact_Sales", "Dim_Customer", "Dim_Product", "Dim_Supplier", "Dim_Store", "Dim_Time"]
WORKING = ["customer_master_data", "product_master_data", "periodic_sales_data", "shed_table"]
OPTIONAL = ["Live_Cache"]
ROLE = {"Fact_Sales": "fact", "Live_Cache": "bonus cache (Section 16)", "customer_master_data": "master data",
        "product_master_data": "master data", "periodic_sales_data": "staging", "shed_table": "load shedding"}


def shed_summary(db):
    r = db.one("SELECT COUNT(*) AS total, COALESCE(SUM(recovered = 1), 0) AS recovered, "
               "COALESCE(SUM(recovered = 0), 0) AS pending, COALESCE(SUM(shed_mode = 'peak'), 0) AS shed_peak, "
               "COALESCE(SUM(shed_mode <> 'peak'), 0) AS shed_non_peak, MIN(shed_time) AS first_shed, "
               "MAX(shed_time) AS last_shed, MIN(recovered_time) AS first_recovered, "
               "MAX(recovered_time) AS last_recovered FROM shed_table")
    return {k: (int(v) if k in ("total", "recovered", "pending", "shed_peak", "shed_non_peak") else v) for k, v in r.items()}


def live_cache_info(db):
    if not db.table_exists("live_cache"):
        return {"available": False, "rows": None,
                "message": "Live_Cache table is not present in this database (direct-load schema)."}
    return {"available": True, "rows": int(db.scalar("SELECT COUNT(*) FROM Live_Cache")), "message": None}


def overview(db):
    k = db.one("SELECT COUNT(*) AS facts, COALESCE(SUM(revenue), 0) AS revenue, "
               "COALESCE(SUM(sales_mode = 'Online'), 0) AS online_facts, "
               "COALESCE(SUM(sales_mode = 'Periodic'), 0) AS periodic_facts, "
               "COALESCE(SUM(CASE WHEN sales_mode = 'Online' THEN revenue END), 0) AS online_revenue, "
               "COALESCE(SUM(CASE WHEN sales_mode = 'Periodic' THEN revenue END), 0) AS periodic_revenue, "
               "COALESCE(SUM(quantity), 0) AS quantity, COUNT(DISTINCT transaction_id) AS carts FROM Fact_Sales")
    exact = db.scalar("SELECT CAST(COALESCE(SUM(revenue), 0) AS CHAR) FROM Fact_Sales")
    kpis = {"facts": int(k["facts"]), "revenue": k["revenue"], "revenue_exact": exact,
            "online_facts": int(k["online_facts"]), "periodic_facts": int(k["periodic_facts"]),
            "online_revenue": k["online_revenue"], "periodic_revenue": k["periodic_revenue"],
            "quantity": int(k["quantity"]), "carts": int(k["carts"]),
            "customers": int(db.scalar("SELECT COUNT(*) FROM Dim_Customer")),
            "products": int(db.scalar("SELECT COUNT(*) FROM Dim_Product")),
            "stores": int(db.scalar("SELECT COUNT(*) FROM Dim_Store")),
            "suppliers": int(db.scalar("SELECT COUNT(*) FROM Dim_Supplier"))}
    monthly = db.rows(
        "SELECT t.year, t.month, t.month_name, "
        "SUM(CASE WHEN f.sales_mode = 'Online' THEN f.revenue ELSE 0 END) AS online_revenue, "
        "SUM(CASE WHEN f.sales_mode = 'Periodic' THEN f.revenue ELSE 0 END) AS periodic_revenue, "
        "SUM(f.revenue) AS revenue, COUNT(*) AS facts "
        "FROM Fact_Sales f JOIN Dim_Time t ON t.time_key = f.time_key "
        "GROUP BY t.year, t.month, t.month_name ORDER BY t.year, t.month")
    stores = db.rows(
        "SELECT s.store_id, s.store_name, s.city, SUM(f.revenue) AS revenue, COUNT(*) AS facts "
        "FROM Fact_Sales f JOIN Dim_Store s ON s.store_key = f.store_key "
        "GROUP BY s.store_id, s.store_name, s.city ORDER BY s.store_id")
    top = db.rows(
        "SELECT p.product_id, p.product_name, p.product_category, SUM(f.revenue) AS revenue, "
        "SUM(f.quantity) AS quantity FROM Fact_Sales f JOIN Dim_Product p ON p.product_key = f.product_key "
        "GROUP BY p.product_key, p.product_id, p.product_name, p.product_category "
        "ORDER BY revenue DESC, p.product_id LIMIT 10")
    span = db.one("SELECT MIN(t.full_date) AS first_date, MAX(t.full_date) AS last_date "
                  "FROM Fact_Sales f JOIN Dim_Time t ON t.time_key = f.time_key")
    return {"kpis": kpis, "revenue_by_month": monthly, "sales_by_store": stores, "top_products": top,
            "date_range": span, "shed": shed_summary(db), "live_cache": live_cache_info(db)}


def pipeline_db(db, project_dir):
    staging = db.one("SELECT COUNT(*) AS total_rows, COALESCE(SUM(released = 1), 0) AS released_rows, "
                     "COUNT(DISTINCT release_hour) AS total_groups, "
                     "COUNT(DISTINCT CASE WHEN released = 1 THEN release_hour END) AS released_groups, "
                     "MAX(released_at) AS last_release FROM periodic_sales_data")
    staging = {k: (int(v) if k != "last_release" else v) for k, v in staging.items()}
    modes = db.rows("SELECT sales_mode, processing_mode, COUNT(*) AS facts, SUM(revenue) AS revenue "
                    "FROM Fact_Sales GROUP BY sales_mode, processing_mode ORDER BY sales_mode")
    log = os.path.join(project_dir, "logs", "unmatched_records.csv")
    unmatched = None
    if os.path.isfile(log):
        with open(log, encoding="utf-8") as f:
            unmatched = max(0, sum(1 for _ in f) - 1)
    return {"staging": staging, "facts_by_mode": modes, "total_facts": sum(int(m["facts"]) for m in modes),
            "live_cache": live_cache_info(db), "shed": shed_summary(db),
            "unmatched_log": {"rows": unmatched if unmatched is not None else 0, "file_present": unmatched is not None,
                              "source": "logs/unmatched_records.csv (written only if a record could not be matched)"}}


def shedding(db):
    summary = shed_summary(db)
    by_group = db.rows(
        "SELECT p.release_hour AS release_group, COUNT(*) AS group_rows, COUNT(s.shed_id) AS shed_rows, "
        "COALESCE(SUM(s.recovered), 0) AS recovered_rows "
        "FROM periodic_sales_data p LEFT JOIN shed_table s ON s.source_record_id = CONCAT('PE-', p.staging_id) "
        "GROUP BY p.release_hour ORDER BY p.release_hour")
    shed_t = db.rows("SELECT DATE_FORMAT(shed_time, '%Y-%m-%d %H:%i') AS minute, COUNT(*) AS n FROM shed_table "
                     "GROUP BY minute ORDER BY minute")
    rec_t = db.rows("SELECT DATE_FORMAT(recovered_time, '%Y-%m-%d %H:%i') AS minute, COUNT(*) AS n FROM shed_table "
                    "WHERE recovered = 1 AND recovered_time IS NOT NULL GROUP BY minute ORDER BY minute")
    minutes = {}
    for r in shed_t:
        minutes.setdefault(r["minute"], {"minute": r["minute"], "shed": 0, "recovered": 0})["shed"] = int(r["n"])
    for r in rec_t:
        minutes.setdefault(r["minute"], {"minute": r["minute"], "shed": 0, "recovered": 0})["recovered"] = int(r["n"])
    timeline, shed_cum, rec_cum = [], 0, 0
    for m in sorted(minutes):
        shed_cum += minutes[m]["shed"]
        rec_cum += minutes[m]["recovered"]
        timeline.append({**minutes[m], "shed_total": shed_cum, "recovered_total": rec_cum, "pending": shed_cum - rec_cum})
    for g in by_group:
        for key in ("group_rows", "shed_rows", "recovered_rows"):
            g[key] = int(g[key])
    return {"summary": summary, "by_group": by_group, "timeline": timeline,
            "note": "Shed and recovery times are the timestamps stored in shed_table by the last pipeline run(s)."}


def warehouse(db):
    present = {r["name"].lower(): r for r in db.rows(
        "SELECT TABLE_NAME AS name, DATA_LENGTH + INDEX_LENGTH AS bytes FROM information_schema.TABLES "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE'")}
    columns = {}
    for c in db.rows("SELECT LOWER(TABLE_NAME) AS t, COLUMN_NAME AS name, COLUMN_TYPE AS type, COLUMN_KEY AS col_key "
                     "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() ORDER BY TABLE_NAME, ORDINAL_POSITION"):
        columns.setdefault(c["t"], []).append({"name": c["name"], "type": c["type"], "key": c["col_key"]})
    tables = []
    for name in STAR + OPTIONAL + WORKING:
        info = present.get(name.lower())
        entry = {"name": name, "role": ROLE.get(name, "dimension"), "available": info is not None,
                 "rows": None, "size_bytes": None, "columns": columns.get(name.lower(), [])}
        if info is not None:
            entry["rows"] = int(db.scalar(f"SELECT COUNT(*) FROM `{info['name']}`"))
            entry["size_bytes"] = int(info["bytes"] or 0)
        tables.append(entry)
    fks = db.rows("SELECT LOWER(TABLE_NAME) AS from_table, COLUMN_NAME AS from_column, "
                  "LOWER(REFERENCED_TABLE_NAME) AS to_table, REFERENCED_COLUMN_NAME AS to_column, "
                  "CONSTRAINT_NAME AS constraint_name FROM information_schema.KEY_COLUMN_USAGE "
                  "WHERE TABLE_SCHEMA = DATABASE() AND REFERENCED_TABLE_NAME IS NOT NULL ORDER BY TABLE_NAME, COLUMN_NAME")
    orphans = db.scalar(
        "SELECT COUNT(*) FROM Fact_Sales f LEFT JOIN Dim_Customer c ON c.customer_key = f.customer_key "
        "LEFT JOIN Dim_Product p ON p.product_key = f.product_key LEFT JOIN Dim_Supplier s ON s.supplier_key = f.supplier_key "
        "LEFT JOIN Dim_Store st ON st.store_key = f.store_key LEFT JOIN Dim_Time t ON t.time_key = f.time_key "
        "WHERE c.customer_key IS NULL OR p.product_key IS NULL OR s.supplier_key IS NULL OR st.store_key IS NULL "
        "OR t.time_key IS NULL")
    return {"tables": tables, "relationships": fks, "facts_without_a_dimension": int(orphans),
            "view_store_quarterly_sales": db.view_exists("store_quarterly_sales")}
