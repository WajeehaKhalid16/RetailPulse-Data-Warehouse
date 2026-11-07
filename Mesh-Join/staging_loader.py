"""
staging_loader.py
Loads the prepared data into the existing MySQL schema (the schema is NOT dropped or recreated):

  customer_master_data  <- Data/customer_master_data.csv   (Master Data R, read later by MESHJOIN)
  product_master_data   <- Data/product_master_data.csv    (incl. supplier_name)
  Dim_Store             <- config.STORES     (the 5 fixed stores of Section 5.4.2)
  Dim_Supplier          <- config.SUPPLIERS  (the 5 fixed suppliers of Section 5.4.3)
  Dim_Time              <- every hour of the loaded date range (time_dimension.py)
  periodic_sales_data   <- the 48 periodic groups, rebuilt from the Excel file with the
                           existing, unchanged cleaning and master-data functions

Dim_Customer, Dim_Product and Fact_Sales are NOT loaded here. They are filled by the DW loader
(Phase 6) from records that have finished both MESHJOIN passes.

Safe to rerun. For each table separately:
  * empty table               -> insert every row in ONE transaction (all or nothing)
  * same rows already present -> skip, nothing is written
  * anything else             -> stop with a message; nothing is deleted, truncated or dropped

Command line (run from the project folder):
    py Mesh-Join/staging_loader.py load     -> load the tables above
    py Mesh-Join/staging_loader.py verify   -> read-only comparison of the database with the sources
The password is typed at run time (hidden) and never printed or stored.
"""

import json
import os
import sys
from collections import Counter
from datetime import date, datetime
from decimal import Decimal

import pandas as pd

import config as cfg
import database as db
from time_dimension import DIM_TIME_COLUMNS, time_key, time_rows

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_DATA_DIR = os.path.join(PROJECT_DIR, "Data")
DEFAULT_EXCEL = os.path.join(DEFAULT_DATA_DIR, "raw", "Online Retail.xlsx")
BATCH_SIZE = 5000
PRICE_STEP = Decimal("0.001")  # unit_price is DECIMAL(10,3)

PERIODIC_COLUMNS = ["staging_id", "transaction_id", "customer_id", "product_id", "quantity", "unit_price",
                    "event_time", "sales_mode", "release_hour", "released"]

# (table name as in create_dw.sql, columns written by this loader) in load order
TABLE_SPECS = [
    ("customer_master_data", cfg.CUSTOMER_MD_COLUMNS),
    ("product_master_data", cfg.PRODUCT_MD_COLUMNS),
    ("Dim_Store", ["store_id", "store_name", "city"]),
    ("Dim_Supplier", ["supplier_id", "supplier_name"]),
    ("Dim_Time", DIM_TIME_COLUMNS),
    ("periodic_sales_data", PERIODIC_COLUMNS),
]


# ------------------------------------------------------------------ source rows (no database)
def read_csv_as_text(path):
    """Every value read as text, exactly as written (no '17850.0', no case change, no NaN)."""
    return pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8")


def rows_from_frame(df, columns):
    missing = [c for c in columns if c not in df.columns]
    if missing:
        raise ValueError(f"columns missing from source: {missing}")
    return [tuple(r) for r in df[columns].itertuples(index=False, name=None)]


def store_rows():
    return [(store_id, name, city) for store_id, (name, city) in sorted(cfg.STORES.items())]


def supplier_rows():
    return [tuple(s) for s in cfg.SUPPLIERS]


def to_price(value):
    """Exact DECIMAL(10,3) value from a float or text price; refuses anything with more than 3 decimals."""
    exact = Decimal(repr(float(value))) if not isinstance(value, str) else Decimal(value)
    rounded = exact.quantize(PRICE_STEP)
    if rounded != exact:
        raise ValueError(f"unit price {value!r} has more than 3 decimals")
    return rounded


def periodic_rows(periodic_df):
    """
    Rows for periodic_sales_data in the order produced by master_data.build_periodic_groups()
    (group, then cart, then event_time). staging_id = 1..n in that order, so the same row always
    gets the same id. release_hour is copied, never recalculated, so no invoice is split.
    """
    hours = periodic_df["release_hour"].tolist()
    if hours != sorted(hours):
        raise ValueError("periodic rows are not in release_hour order")
    rows = []
    for i, r in enumerate(periodic_df.itertuples(index=False), start=1):
        if r.sales_mode != cfg.PERIODIC:
            raise ValueError(f"row {i} is not Periodic: {r.sales_mode!r}")
        rows.append((i, str(r.transaction_id), str(r.customer_id), str(r.product_id), int(r.quantity),
                     to_price(r.unit_price), pd.Timestamp(r.event_time).to_pydatetime(), cfg.PERIODIC,
                     int(r.release_hour), 0))
    return rows


def build_periodic_frame(excel_path):
    """Rebuild the 48 groups with the existing, unchanged functions (nothing is written to disk)."""
    from data_cleaning import run_cleaning
    from master_data import add_sales_mode_and_store, build_periodic_groups
    clean_df, _ = run_cleaning(excel_path)  # no counts file path -> the saved JSON is not touched
    return build_periodic_groups(add_sales_mode_and_store(clean_df))


def load_stats(data_dir):
    with open(os.path.join(data_dir, "preparation_stats.json"), encoding="utf-8") as f:
        prep = json.load(f)
    with open(os.path.join(data_dir, "cleaning_counts.json"), encoding="utf-8") as f:
        counts = json.load(f)
    return prep, counts


def build_sources(excel_path, data_dir):
    """All source rows, keyed by table name. Checks them against the Phase 3 statistics first."""
    prep, counts = load_stats(data_dir)
    customers = rows_from_frame(read_csv_as_text(os.path.join(data_dir, "customer_master_data.csv")),
                                cfg.CUSTOMER_MD_COLUMNS)
    products = rows_from_frame(read_csv_as_text(os.path.join(data_dir, "product_master_data.csv")),
                               cfg.PRODUCT_MD_COLUMNS)
    first_day = datetime.strptime(counts["event_time_min"][:10], "%Y-%m-%d").date()
    last_day = datetime.strptime(counts["event_time_max"][:10], "%Y-%m-%d").date()
    periodic_df = build_periodic_frame(excel_path)
    periodic = periodic_rows(periodic_df)

    sizes = Counter(r[8] for r in periodic)
    problems = []
    if len(customers) != prep["customers"]:
        problems.append(f"customer CSV has {len(customers)} rows, Phase 3 reported {prep['customers']}")
    if len(products) != prep["products"]:
        problems.append(f"product CSV has {len(products)} rows, Phase 3 reported {prep['products']}")
    if len(periodic) != prep["periodic_sales_records"]:
        problems.append(f"rebuilt periodic data has {len(periodic)} rows, Phase 3 reported {prep['periodic_sales_records']}")
    if len(sizes) != prep["periodic_groups"] or min(sizes.values()) != prep["smallest_group_sales_records"] \
            or max(sizes.values()) != prep["largest_group_sales_records"]:
        problems.append(f"rebuilt groups ({len(sizes)} groups, {min(sizes.values())}-{max(sizes.values())} rows) "
                        f"differ from Phase 3")
    if problems:
        raise RuntimeError("Source data does not match the verified Phase 3 results:\n  " + "\n  ".join(problems))

    return {
        "customer_master_data": customers,
        "product_master_data": products,
        "Dim_Store": store_rows(),
        "Dim_Supplier": supplier_rows(),
        "Dim_Time": time_rows(first_day, last_day),
        "periodic_sales_data": periodic,
    }, prep


# ------------------------------------------------------------------ comparison helpers
def canon(value):
    """One text form for a value, whether it came from a source file or from MySQL."""
    if isinstance(value, Decimal):
        return f"{value:.3f}"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8")
    return str(value)


def canon_rows(rows):
    return Counter(tuple(canon(v) for v in r) for r in rows)


def decide_action(existing_count, same_rows):
    """insert (empty) / skip (identical) / stop (anything else)."""
    if existing_count == 0:
        return "insert"
    return "skip" if same_rows else "stop"


# ------------------------------------------------------------------ database work
def text_set(rows):
    """First column of each row as text (binary-collation columns may arrive as bytes)."""
    return {canon(r[0]) for r in rows}


def db_rows(conn, table, columns):
    cols = ", ".join(f"`{c}`" for c in columns)
    return db.fetch_all(conn, f"SELECT {cols} FROM `{table}`")


def count_rows(conn, table):
    return db.fetch_one(conn, f"SELECT COUNT(*) FROM `{table}`")[0]


def insert_all(conn, table, columns, rows):
    """Insert every row in one transaction. Any error -> rollback, table stays as it was."""
    cols = ", ".join(f"`{c}`" for c in columns)
    marks = ", ".join(["%s"] * len(columns))
    sql = f"INSERT INTO `{table}` ({cols}) VALUES ({marks})"
    cur = conn.cursor()
    try:
        conn.rollback()  # end the read-only snapshot of the earlier SELECTs; nothing was written yet
        for start in range(0, len(rows), BATCH_SIZE):
            cur.executemany(sql, rows[start:start + BATCH_SIZE])
        cur.execute(f"SELECT COUNT(*) FROM `{table}`")
        after = cur.fetchone()[0]
        if after != len(rows):
            raise RuntimeError(f"{table}: {after} rows after insert, expected {len(rows)}")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()


def load_table(conn, table, columns, rows):
    existing = count_rows(conn, table)
    same = existing == len(rows) and canon_rows(db_rows(conn, table, columns)) == canon_rows(rows)
    action = decide_action(existing, same)
    if action == "insert":
        insert_all(conn, table, columns, rows)
        print(f"  {table:22s} inserted {len(rows):,} rows")
    elif action == "skip":
        print(f"  {table:22s} already loaded ({existing:,} identical rows) - skipped")
    else:
        extra = ""
        if table == "periodic_sales_data":
            released = db.fetch_one(conn, "SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1")[0]
            if released:
                extra = f" {released:,} rows are already released, so the table is in use."
        print(f"  {table:22s} STOPPED: it has {existing:,} rows that differ from the {len(rows):,} source rows.{extra}")
        print("  Nothing was changed in this table. Ask before deleting or recreating anything.")
    return action


def run_load(settings, excel_path, data_dir):
    print("Building source rows (cleaning is re-run in memory; no file is written) ...")
    sources, _ = build_sources(excel_path, data_dir)
    conn = db.connect(settings)
    try:
        print(f"Loading into database '{settings['database']}':")
        for table, columns in TABLE_SPECS:
            if load_table(conn, table, columns, sources[table]) == "stop":
                print("LOAD: STOPPED (see message above)")
                return False
    finally:
        conn.close()
    print("LOAD: COMPLETED. Next: py Mesh-Join/staging_loader.py verify")
    return True


# ------------------------------------------------------------------ verification (read-only)
class Checks:
    def __init__(self):
        self.failed = []

    def check(self, ok, message):
        print(f"  {'PASS' if ok else 'FAIL'}  {message}")
        if not ok:
            self.failed.append(message)


def online_hours_and_ids(data_dir):
    online = read_csv_as_text(os.path.join(data_dir, "online_sales_stream.csv"))
    t = online["event_time"]
    hours = set((t.str[0:4] + t.str[5:7] + t.str[8:10] + t.str[11:13]).astype(int))
    return online, hours


def run_verify(settings, excel_path, data_dir):
    print("Building source rows for comparison (read-only) ...")
    sources, prep = build_sources(excel_path, data_dir)
    online, online_hours = online_hours_and_ids(data_dir)
    c = Checks()
    conn = db.connect(settings)
    try:
        q = lambda sql, p=None: db.fetch_one(conn, sql, p)[0]  # noqa: E731

        empty = [t for t, _ in TABLE_SPECS if count_rows(conn, t) == 0]
        if empty:
            print(f"These tables are still empty: {', '.join(empty)}")
            print("Nothing to verify yet. Run first:  py Mesh-Join/staging_loader.py load")
            print("STAGING VERIFICATION: NOT RUN (tables not loaded)")
            return False

        print("1. Row counts")
        for table, columns in TABLE_SPECS:
            n = count_rows(conn, table)
            c.check(n == len(sources[table]), f"{table}: {n:,} rows (source {len(sources[table]):,})")
        for table in ("Dim_Customer", "Dim_Product", "Fact_Sales", "shed_table"):
            n = count_rows(conn, table)
            c.check(n == 0, f"{table}: {n} rows (must stay empty until MESHJOIN/DW loading)")
        total = len(online) + len(sources["periodic_sales_data"])
        c.check(total == prep["cleaned_sales_records"],
                f"online CSV {len(online):,} + periodic {len(sources['periodic_sales_data']):,} = {total:,} "
                f"(cleaned {prep['cleaned_sales_records']:,})")

        print("2. Exact contents (every row compared, case-sensitive)")
        for table, columns in TABLE_SPECS:
            db_counter = canon_rows(db_rows(conn, table, columns))
            src_counter = canon_rows(sources[table])
            missing = sum((src_counter - db_counter).values())
            extra = sum((db_counter - src_counter).values())
            c.check(missing == 0 and extra == 0, f"{table}: missing {missing}, extra/changed {extra}")

        print("3. Periodic records: duplicates and identity")
        c.check(q("SELECT COUNT(*) - COUNT(DISTINCT staging_id) FROM periodic_sales_data") == 0,
                "staging_id unique")
        c.check(q("SELECT MIN(staging_id) FROM periodic_sales_data") == 1 and
                q("SELECT MAX(staging_id) FROM periodic_sales_data") == len(sources["periodic_sales_data"]),
                "staging_id runs 1..n with no gaps")
        dup_sql = """SELECT COALESCE(SUM(n - 1), 0) FROM (
                       SELECT COUNT(*) AS n FROM periodic_sales_data
                       GROUP BY transaction_id, customer_id, product_id, quantity, unit_price, event_time
                       HAVING COUNT(*) > 1) d"""
        src_items = Counter(r[1:7] for r in sources["periodic_sales_data"])
        src_dups = sum(n - 1 for n in src_items.values() if n > 1)
        db_dups = int(q(dup_sql))
        c.check(db_dups == src_dups,
                f"identical duplicate line items: database {db_dups:,} = source {src_dups:,} (real data, kept)")

        print("4. Groups and invoices")
        c.check(q("SELECT COUNT(DISTINCT release_hour) FROM periodic_sales_data") == 48, "48 distinct groups")
        c.check(q("SELECT MIN(release_hour) FROM periodic_sales_data") == 0 and
                q("SELECT MAX(release_hour) FROM periodic_sales_data") == 47, "groups numbered 0..47")
        smallest = q("SELECT MIN(n) FROM (SELECT COUNT(*) n FROM periodic_sales_data GROUP BY release_hour) g")
        largest = q("SELECT MAX(n) FROM (SELECT COUNT(*) n FROM periodic_sales_data GROUP BY release_hour) g")
        c.check(smallest == prep["smallest_group_sales_records"] and largest == prep["largest_group_sales_records"],
                f"group sizes {smallest}-{largest} sales records")
        split = q("""SELECT COUNT(*) FROM (SELECT transaction_id FROM periodic_sales_data
                     GROUP BY transaction_id HAVING COUNT(DISTINCT release_hour) > 1) s""")
        c.check(split == 0, f"invoices split across groups: {split}")
        periodic_invoices = text_set(db.fetch_all(conn, "SELECT DISTINCT transaction_id FROM periodic_sales_data"))
        overlap = periodic_invoices & set(online["transaction_id"])
        c.check(not overlap, f"invoices in both online CSV and periodic table: {len(overlap)}")
        c.check(len(periodic_invoices) == prep["periodic_carts"],
                f"periodic invoices (carts): {len(periodic_invoices):,}")

        print("5. Initial release state")
        c.check(q("SELECT COUNT(*) FROM periodic_sales_data WHERE released <> 0 OR released_at IS NOT NULL") == 0,
                "every row released = 0 and released_at empty")
        c.check(q("SELECT COUNT(*) FROM periodic_sales_data WHERE sales_mode <> 'Periodic'") == 0,
                "every row sales_mode = Periodic")

        print("6. Ids exist in the Master Data (exact, case-sensitive)")
        no_cust = q("""SELECT COUNT(*) FROM periodic_sales_data p
                       LEFT JOIN customer_master_data c ON c.customer_id = p.customer_id
                       WHERE c.customer_id IS NULL""")
        no_prod = q("""SELECT COUNT(*) FROM periodic_sales_data p
                       LEFT JOIN product_master_data m ON m.product_id = p.product_id
                       WHERE m.product_id IS NULL""")
        c.check(no_cust == 0 and no_prod == 0,
                f"periodic rows without customer MD: {no_cust}, without product MD: {no_prod}")
        md_customers = text_set(db.fetch_all(conn, "SELECT customer_id FROM customer_master_data"))
        md_products = text_set(db.fetch_all(conn, "SELECT product_id FROM product_master_data"))
        c.check(set(online["customer_id"]) <= md_customers and set(online["product_id"]) <= md_products,
                "every online customer_id and product_id exists in the Master Data tables")

        print("7. Product id case")
        csv_products = {r[0] for r in sources["product_master_data"]}
        c.check(md_products == csv_products, "product ids in MySQL = product ids in CSV (exact text)")
        distinct = q("SELECT COUNT(DISTINCT product_id) FROM product_master_data")
        c.check(distinct == len(csv_products), f"COUNT(DISTINCT product_id) = {distinct:,}")
        upper = q("SELECT COUNT(*) FROM product_master_data WHERE product_id = %s", ("85123A",))
        lower = q("SELECT COUNT(*) FROM product_master_data WHERE product_id = %s", ("85123a",))
        c.check(upper == 1 and lower == 0, f"lookup '85123A' -> {upper} row, '85123a' -> {lower} rows")

        print("8. Dim_Time")
        spots = {2010120100: ("Winter", "H2", "Weekday", 4), 2011030112: ("Spring", "H1", "Weekday", 1),
                 2011063023: ("Summer", "H1", "Weekday", 2), 2011070100: ("Summer", "H2", "Weekday", 3),
                 2010120410: ("Winter", "H2", "Weekend", 4), 2011091511: ("Fall", "H2", "Weekday", 3)}
        for key, expected in spots.items():
            row = db.fetch_one(conn, "SELECT season, half_year, day_type, quarter FROM Dim_Time WHERE time_key = %s",
                               (key,))
            c.check(row is not None and tuple(row) == expected, f"time_key {key}: {tuple(row) if row else None}")
        time_keys = {r[0] for r in db.fetch_all(conn, "SELECT time_key FROM Dim_Time")}
        periodic_hours = {time_key(r[6]) for r in sources["periodic_sales_data"]}
        missing_hours = (online_hours | periodic_hours) - time_keys
        c.check(not missing_hours, f"every sales hour has a Dim_Time row (missing: {len(missing_hours)}); "
                                   f"{len(online_hours | periodic_hours):,} hours have sales")

        print("Master Data partitions (500 tuples each), counted from the loaded tables:")
        for table in ("customer_master_data", "product_master_data"):
            n = count_rows(conn, table)
            print(f"  {table}: {n:,} tuples -> {-(-n // cfg.PARTITION_SIZE)} partitions")
    finally:
        conn.close()

    print("-" * 60)
    if c.failed:
        print(f"STAGING VERIFICATION: FAILED ({len(c.failed)} checks)")
        return False
    print("STAGING VERIFICATION: PASSED")
    return True


if __name__ == "__main__":
    action = sys.argv[1] if len(sys.argv) > 1 else ""
    if action not in ("load", "verify"):
        print(__doc__)
        sys.exit(1)
    try:
        excel = db.ask("Path of Online Retail.xlsx", DEFAULT_EXCEL)
        s = db.prompt_connection_settings(ask_database=True)
        ok = run_load(s, excel, DEFAULT_DATA_DIR) if action == "load" else run_verify(s, excel, DEFAULT_DATA_DIR)
        sys.exit(0 if ok else 1)
    except (db.MySQLError, RuntimeError, ValueError, OSError) as e:
        print(f"ERROR: {e}")
        sys.exit(1)
