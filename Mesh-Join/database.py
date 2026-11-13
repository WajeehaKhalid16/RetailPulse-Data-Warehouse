"""
database.py
All MySQL access for the project lives here (connection, schema checks; later: loading
and partition reads). Credentials are typed by the user at run time; the password is read
with getpass and never stored in code or files. All SQL with values uses parameters (%s).

Command line (run from the project folder):
    py Mesh-Join/database.py check     -> test the connection, show server settings
    py Mesh-Join/database.py create    -> run Create-DW/create_dw.sql statement by statement
    py Mesh-Join/database.py verify    -> verify tables, columns, keys and collations
"""

import getpass
import sys

try:
    import mysql.connector
    from mysql.connector import Error as MySQLError
except ImportError:  # clear message instead of a traceback
    mysql = None
    MySQLError = Exception

DEFAULT_HOST = "localhost"
DEFAULT_PORT = 3306
DEFAULT_DATABASE = "retail_dw"

STAR_TABLES = ["dim_customer", "dim_product", "dim_supplier", "dim_store", "dim_time", "fact_sales"]
WORKING_TABLES = ["customer_master_data", "product_master_data", "periodic_sales_data", "shed_table"]
# Section 16 bonus table: created by create_dw.sql, used only with main.py --live-cache. Databases created
# before the bonus do not have it; verify checks it only when it is present.
BONUS_TABLES = ["live_cache"]
EXPECTED_FKS = {  # fact column -> referenced dimension table
    "customer_key": "dim_customer", "product_key": "dim_product", "supplier_key": "dim_supplier",
    "store_key": "dim_store", "time_key": "dim_time",
}
BUSINESS_KEY_COLUMNS = [  # (table, column) that must compare case-sensitively
    ("dim_customer", "customer_id"), ("dim_product", "product_id"), ("dim_supplier", "supplier_id"),
    ("fact_sales", "transaction_id"), ("fact_sales", "source_record_id"),
    ("customer_master_data", "customer_id"), ("product_master_data", "product_id"),
    ("product_master_data", "supplier_id"),
    ("periodic_sales_data", "transaction_id"), ("periodic_sales_data", "customer_id"),
    ("periodic_sales_data", "product_id"),
    ("shed_table", "transaction_id"), ("shed_table", "customer_id"), ("shed_table", "product_id"),
    ("live_cache", "source_record_id"), ("live_cache", "transaction_id"),
]


# ------------------------------------------------------------------ connection
def ask(prompt, default=None):
    text = input(f"{prompt}" + (f" [{default}]" if default is not None else "") + ": ").strip()
    return text if text else default


def prompt_connection_settings(ask_database=True):
    """Ask for host, port, database, user and password (password hidden)."""
    settings = {
        "host": ask("MySQL host", DEFAULT_HOST),
        "port": int(ask("MySQL port", str(DEFAULT_PORT))),
        "user": ask("MySQL user name", "root"),
    }
    if ask_database:
        settings["database"] = ask("Database name", DEFAULT_DATABASE)
    settings["password"] = getpass.getpass("MySQL password (hidden): ")
    return settings


def connect(settings):
    """Open a connection. Raises a clear error if the connector is missing."""
    if mysql is None:
        raise RuntimeError("mysql-connector-python is not installed. "
                           "Run: py -m pip install -r Mesh-Join/requirements.txt")
    params = dict(settings)
    params.setdefault("autocommit", False)
    params["use_pure"] = params.get("use_pure", False)
    return mysql.connector.connect(**params)


def fetch_all(conn, sql, params=None):
    cur = conn.cursor()
    try:
        cur.execute(sql, params or ())
        return cur.fetchall()
    finally:
        cur.close()


def fetch_one(conn, sql, params=None):
    rows = fetch_all(conn, sql, params)
    return rows[0] if rows else None


# ------------------------------------------------------------------ check
def check_connection(settings):
    """Connect without choosing a database and print the server settings that matter here."""
    conn = connect({k: v for k, v in settings.items() if k != "database"})
    try:
        version = fetch_one(conn, "SELECT VERSION()")[0]
        print(f"Connected to MySQL server version {version}")
        major = int(version.split(".")[0])
        print(f"  MySQL 8 or newer (needed for window functions / CHECK constraints): {'YES' if major >= 8 else 'NO'}")
        for var in ["character_set_server", "collation_server", "lower_case_table_names", "sql_mode", "time_zone"]:
            row = fetch_one(conn, "SHOW VARIABLES LIKE %s", (var,))
            print(f"  {var} = {row[1] if row else '?'}")
        exists = fetch_one(conn, "SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = %s",
                           (settings.get("database", DEFAULT_DATABASE),))[0]
        print(f"  database '{settings.get('database', DEFAULT_DATABASE)}' exists: {'YES' if exists else 'NO (create_dw.sql will create it)'}")
        return version
    finally:
        conn.close()


# ------------------------------------------------------------------ run create_dw.sql
def split_sql_script(text):
    """Split a SQL script into statements: drop '--' comment lines, split on ';' at line end."""
    lines = [ln for ln in text.splitlines() if not ln.strip().startswith("--")]
    statements, current = [], []
    for ln in lines:
        current.append(ln)
        if ln.rstrip().endswith(";"):
            stmt = "\n".join(current).strip().rstrip(";").strip()
            if stmt:
                statements.append(stmt)
            current = []
    rest = "\n".join(current).strip()
    if rest:
        statements.append(rest)
    return statements


def describe_existing(conn, db):
    """List existing tables/views in db with row counts (read-only)."""
    rows = fetch_all(conn, "SELECT TABLE_NAME, TABLE_TYPE FROM information_schema.TABLES "
                           "WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME", (db,))
    if not rows:
        print(f"  database '{db}' is empty or does not exist")
        return rows
    for name, kind in rows:
        count = fetch_one(conn, f"SELECT COUNT(*) FROM `{db}`.`{name}`")[0] if kind == "BASE TABLE" else "-"
        print(f"  {name:28s} {kind:10s} rows: {count}")
    return rows


def run_sql_script(settings, script_path):
    """Run create_dw.sql statement by statement, printing each result. Asks before dropping anything."""
    with open(script_path, encoding="utf-8") as f:
        statements = split_sql_script(f.read())
    conn = connect({k: v for k, v in settings.items() if k != "database"})
    try:
        target = next((s.split()[1].strip("`;") for s in statements if s.upper().startswith("USE ")), DEFAULT_DATABASE)
        print(f"Script: {script_path}  ({len(statements)} statements, target database: {target})")
        print(f"Existing objects in '{target}' BEFORE running the script:")
        existing = describe_existing(conn, target)
        if existing:
            answer = input(f"The script will DROP the project view/tables listed in it inside '{target}' "
                           f"and recreate them empty. Type YES to continue: ").strip()
            if answer != "YES":
                print("Cancelled. Nothing was changed.")
                return False
        cur = conn.cursor()
        for i, stmt in enumerate(statements, 1):
            first_line = " ".join(stmt.split())[:90]
            cur.execute(stmt)
            if cur.with_rows:
                cur.fetchall()
            print(f"  [{i:02d}/{len(statements)}] OK  {first_line}")
        conn.commit()
        cur.close()
        print(f"Objects in '{target}' AFTER running the script:")
        describe_existing(conn, target)
        print("CREATE SCRIPT: COMPLETED")
        return True
    finally:
        conn.close()


# ------------------------------------------------------------------ verify schema
EXPECTED_COLUMNS = {
    "dim_customer": ["customer_key", "customer_id", "gender", "age_group", "occupation", "city_category",
                     "stay_in_current_city_years", "marital_status"],
    "dim_product": ["product_key", "product_id", "product_name", "product_category"],
    "dim_supplier": ["supplier_key", "supplier_id", "supplier_name"],
    "dim_store": ["store_key", "store_id", "store_name", "city"],
    "dim_time": ["time_key", "full_date", "hour", "day_of_month", "month", "month_name", "quarter", "year",
                 "day_of_week", "day_name", "day_type", "season", "half_year"],
    "fact_sales": ["sales_key", "source_record_id", "transaction_id", "customer_key", "product_key", "supplier_key",
                   "store_key", "time_key", "quantity", "revenue", "sales_mode", "processing_mode"],
    "customer_master_data": ["customer_id", "gender", "age_group", "occupation", "city_category",
                             "stay_in_current_city_years", "marital_status"],
    "product_master_data": ["product_id", "product_name", "product_category", "supplier_id", "supplier_name"],
    "periodic_sales_data": ["staging_id", "transaction_id", "customer_id", "product_id", "quantity", "unit_price",
                            "event_time", "sales_mode", "release_hour", "released", "released_at"],
    "shed_table": ["shed_id", "source_record_id", "transaction_id", "customer_id", "product_id", "quantity",
                   "unit_price", "event_time", "sales_mode", "processing_mode", "shed_time", "shed_mode",
                   "recovered", "recovered_time"],
    "live_cache": ["cache_id", "source_record_id", "transaction_id", "customer_key", "product_key", "supplier_key",
                   "store_key", "time_key", "quantity", "revenue", "sales_mode", "processing_mode", "cached_at"],
}


def verify_columns(conn, db, problems, present=None):
    """Print every column (type, null, key, collation) and compare with the expected list.
    A bonus table that is not present is reported and skipped (it is optional)."""
    print("Columns (name, type, nullable, key, collation):")
    for table, expected in EXPECTED_COLUMNS.items():
        if table in BONUS_TABLES and present is not None and table not in present:
            print(f"  {table} [not present - Section 16 bonus table, optional]")
            continue
        rows = fetch_all(conn, """
            SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY, COALESCE(COLLATION_NAME, '-')
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA = %s AND LOWER(TABLE_NAME) = %s ORDER BY ORDINAL_POSITION""", (db, table))
        actual = [r[0] for r in rows]
        status = "OK" if actual == expected else "MISMATCH"
        print(f"  {table} [{status}]")
        for name, ctype, nullable, key, coll in rows:
            print(f"      {name:28s} {ctype:20s} null={nullable:3s} key={key or '-':3s} {coll}")
        if actual != expected:
            problems.append(f"{table}: columns {actual} differ from expected {expected}")


def verify_schema(settings):
    """Checks tables, primary keys, foreign keys, collations, the view slot, and case sensitivity."""
    conn = connect(settings)
    db = settings["database"]
    problems = []
    try:
        actual_names = {r[0].lower(): r[0] for r in fetch_all(
            conn, "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE'", (db,))}
        tables = set(actual_names)
        print(f"Tables in '{db}': {sorted(tables)}")
        for t in STAR_TABLES + WORKING_TABLES:
            if t not in tables:
                problems.append(f"missing table {t}")
        verify_columns(conn, db, problems, tables)

        pks = {r[0].lower(): r[1] for r in fetch_all(conn, """
            SELECT TABLE_NAME, GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION)
            FROM information_schema.KEY_COLUMN_USAGE
            WHERE TABLE_SCHEMA = %s AND CONSTRAINT_NAME = 'PRIMARY' GROUP BY TABLE_NAME""", (db,))}
        print("Primary keys:")
        for t in STAR_TABLES + WORKING_TABLES:
            print(f"  {t:22s} {pks.get(t, 'NONE')}")
            if t not in pks:
                problems.append(f"no primary key on {t}")

        fks = {r[0].lower(): r[1].lower() for r in fetch_all(conn, """
            SELECT COLUMN_NAME, REFERENCED_TABLE_NAME FROM information_schema.KEY_COLUMN_USAGE
            WHERE TABLE_SCHEMA = %s AND LOWER(TABLE_NAME) = 'fact_sales' AND REFERENCED_TABLE_NAME IS NOT NULL""", (db,))}
        print("Foreign keys on Fact_Sales:")
        for col, ref in EXPECTED_FKS.items():
            print(f"  {col:14s} -> {fks.get(col, 'MISSING')}")
            if fks.get(col) != ref:
                problems.append(f"foreign key {col} -> {ref} missing")

        checks = fetch_one(conn, """SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS
                                   WHERE TABLE_SCHEMA = %s AND CONSTRAINT_TYPE = 'CHECK'""", (db,))[0]
        print(f"CHECK constraints: {checks}")

        if "live_cache" in tables:
            cache_fks = {r[0].lower(): r[1].lower() for r in fetch_all(conn, """
                SELECT COLUMN_NAME, REFERENCED_TABLE_NAME FROM information_schema.KEY_COLUMN_USAGE
                WHERE TABLE_SCHEMA = %s AND LOWER(TABLE_NAME) = 'live_cache' AND REFERENCED_TABLE_NAME IS NOT NULL""", (db,))}
            print("Foreign keys on Live_Cache (Section 16 bonus):")
            for col, ref in EXPECTED_FKS.items():
                print(f"  {col:14s} -> {cache_fks.get(col, 'MISSING')}")
                if cache_fks.get(col) != ref:
                    problems.append(f"Live_Cache foreign key {col} -> {ref} missing")
            if "live_cache" not in pks:
                problems.append("no primary key on live_cache")
        else:
            print("Live_Cache (Section 16 bonus): not present - only needed for main.py --live-cache")

        print("Business-key collations (must be utf8mb4_bin):")
        for t, c in BUSINESS_KEY_COLUMNS:
            if t in BONUS_TABLES and t not in tables:
                continue
            row = fetch_one(conn, """SELECT COLLATION_NAME FROM information_schema.COLUMNS
                                     WHERE TABLE_SCHEMA = %s AND LOWER(TABLE_NAME) = %s AND COLUMN_NAME = %s""", (db, t, c))
            coll = row[0] if row else "MISSING"
            print(f"  {t}.{c}: {coll}")
            if coll != "utf8mb4_bin":
                problems.append(f"{t}.{c} collation is {coll}")

        view = fetch_one(conn, "SELECT COUNT(*) FROM information_schema.VIEWS WHERE TABLE_SCHEMA = %s "
                               "AND LOWER(TABLE_NAME) = 'store_quarterly_sales'", (db,))[0]
        print(f"STORE_QUARTERLY_SALES view present: {'yes' if view else 'no (expected: it is created in Q20)'}")

        # Live case-sensitivity test on a temporary copy of the product id column type
        cur = conn.cursor()
        cur.execute(f"CREATE TEMPORARY TABLE tmp_case_check LIKE `{actual_names.get('product_master_data', 'product_master_data')}`")
        try:
            cur.executemany("INSERT INTO tmp_case_check VALUES (%s, %s, %s, %s, %s)",
                            [("85123A", "UPPER", "Other", "SUP01", "x"), ("85123a", "lower", "Other", "SUP01", "x")])
        except MySQLError as e:
            print(f"  inserting 85123A and 85123a failed: {e}")
        rows = fetch_one(conn, "SELECT COUNT(*) FROM tmp_case_check")[0]
        match = fetch_one(conn, "SELECT product_name FROM tmp_case_check WHERE product_id = %s", ("85123a",))
        cur.execute("DROP TEMPORARY TABLE tmp_case_check")
        cur.close()
        conn.rollback()
        ok = rows == 2 and match and match[0] == "lower"
        print(f"Case-sensitivity test: 85123A and 85123a stored as {rows} rows; "
              f"lookup '85123a' -> {match[0] if match else None}: {'PASS' if ok else 'FAIL'}")
        if not ok:
            problems.append("product_id comparison is not case-sensitive")

        counts = {t: fetch_one(conn, f"SELECT COUNT(*) FROM `{actual_names[t]}`")[0]
                  for t in STAR_TABLES + WORKING_TABLES if t in tables}
        print(f"Row counts: {counts}")
    finally:
        conn.close()

    print("-" * 60)
    if problems:
        print("SCHEMA VERIFICATION: FAILED")
        for p in problems:
            print("  -", p)
        return False
    print("SCHEMA VERIFICATION: PASSED")
    return True


if __name__ == "__main__":
    action = sys.argv[1] if len(sys.argv) > 1 else ""
    if action not in ("check", "create", "verify"):
        print(__doc__)
        sys.exit(1)
    try:
        s = prompt_connection_settings(ask_database=True)
        if action == "check":
            result = check_connection(s)
        elif action == "create":
            script = sys.argv[2] if len(sys.argv) > 2 else "Create-DW/create_dw.sql"
            result = run_sql_script(s, script)
        else:
            result = verify_schema(s)
        sys.exit(0 if result else 1)
    except (MySQLError, RuntimeError) as e:
        print(f"ERROR: {e}")
        sys.exit(1)
