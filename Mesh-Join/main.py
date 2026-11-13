"""
main.py - the program (assignment Sections 6 and 9).

    py Mesh-Join/main.py [--peak 80] [--non-peak 10] [--hour-seconds 60] [--mode peak|non-peak]
    (or, from the project folder:  py main.py ...  - a launcher for this file)

Order of work (Section 9):
  1. Ask for the connection details (host, port, database, user, hidden password), the online file
     path and the source Excel path; validate them. The password is never printed or stored.
  2. Preparation (Section 9 step 2), reusing the existing modules:
       read + clean the Excel file (data_cleaning)  -> prints before/after counts
       Master Data, online file, 48 periodic groups  (master_data)
       the prepared files are compared with those already on disk: missing -> written, identical
       -> reused, different -> replaced only after the user types YES
       schema (Create-DW/create_dw.sql): all project tables present -> verified (database.py);
       none present -> created only after YES; anything else -> stop
       Master Data, Dim_Store, Dim_Supplier, Dim_Time and periodic_sales_data loaded with
       staging_loader (empty -> insert, identical -> skip, in use -> checked, different -> stop)
  3. Print the run settings, then start the three threads (pipeline.py), each with its own
     connection: PeriodicThread (staging), MeshJoinThread (Master Data reader + loader/shed table).
     OnlineThread reads the CSV file and needs no connection.
  4. Facts are loaded by MeshJoinThread while it runs (no Section 16 cache table).
  5. Commands are accepted until quit: online, periodic, both, peak, non-peak, status, quit
     (+ speed <peak|non-peak> <t/s>).
"""

import filecmp
import getpass
import os
import re
import shutil
import sys
import tempfile
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import config as cfg  # noqa: E402
import database as db  # noqa: E402
import staging_loader as sl  # noqa: E402
from data_cleaning import run_cleaning  # noqa: E402
from dw_loader import DWLoader, MySQLWarehouse  # noqa: E402
from load_shedding import MySQLShedStore  # noqa: E402
from master_data import prepare_all, print_stats, write_outputs  # noqa: E402
from meshjoin import MeshJoin, MySQLPartitionReader  # noqa: E402
from periodic_thread import MySQLStagingSource  # noqa: E402
from pipeline import Pipeline  # noqa: E402
from run_control import RunControl, parse_run_options  # noqa: E402
from stream_buffer import StreamBuffer  # noqa: E402
from time_dimension import time_rows  # noqa: E402

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(PROJECT_DIR, "Data")
CREATE_SCRIPT = os.path.join(PROJECT_DIR, "Create-DW", "create_dw.sql")
DEFAULT_ONLINE_FILE = os.path.join(DATA_DIR, "online_sales_stream.csv")
DEFAULT_EXCEL = os.path.join(DATA_DIR, "raw", "Online Retail.xlsx")
PROJECT_TABLES = db.STAR_TABLES + db.WORKING_TABLES


class PreparationError(Exception):
    """Preparation could not finish safely; no thread was started."""


# ------------------------------------------------------------------ 1. settings
def ask_settings(ask=input, secret=getpass.getpass):
    def q(prompt, default):
        text = ask(f"{prompt} [{default}]: ").strip()
        return text if text else default
    s = {
        "host": q("MySQL host", db.DEFAULT_HOST),
        "port": q("MySQL port", str(db.DEFAULT_PORT)),
        "database": q("Database name", db.DEFAULT_DATABASE),
        "user": q("MySQL user name", "root"),
    }
    s["password"] = secret("MySQL password (hidden): ")
    paths = {"online_file": q("Path of the online file (online_sales_stream.csv)", DEFAULT_ONLINE_FILE),
             "excel": q("Path of the source file (Online Retail.xlsx)", DEFAULT_EXCEL)}
    return s, paths


def validate_settings(settings, paths):
    """Returns a list of problems (empty = valid). Never includes the password."""
    problems = []
    if not settings.get("host"):
        problems.append("host is empty")
    try:
        port = int(settings.get("port"))
        if not 1 <= port <= 65535:
            raise ValueError
        settings["port"] = port
    except (TypeError, ValueError):
        problems.append(f"port {settings.get('port')!r} is not a number between 1 and 65535")
    if not re.fullmatch(r"[A-Za-z0-9_]{1,64}", settings.get("database") or ""):
        problems.append("database name may only contain letters, digits and _")
    if not settings.get("user"):
        problems.append("user name is empty")
    if not os.path.isfile(paths.get("excel") or ""):
        problems.append(f"source file not found: {paths.get('excel')}")
    online_dir = os.path.dirname(os.path.abspath(paths.get("online_file") or "")) if paths.get("online_file") else ""
    if not paths.get("online_file") or not os.path.isdir(online_dir):
        problems.append(f"folder of the online file does not exist: {paths.get('online_file')}")
    return problems


# ------------------------------------------------------------------ 2a. prepared files
def same_content(path_a, path_b):
    """
    Byte-for-byte equal once line endings are normalised (CRLF -> LF). pandas.to_csv and json
    text files use the operating system's line ending, so the same data written on Windows (CRLF)
    and on Linux (LF) differs only there. Every other byte must match exactly.
    """
    if filecmp.cmp(path_a, path_b, shallow=False):
        return True
    with open(path_a, "rb") as fa, open(path_b, "rb") as fb:
        return fa.read().replace(b"\r\n", b"\n") == fb.read().replace(b"\r\n", b"\n")


def sync_prepared_file(new_path, target, confirm, out=print):
    """Missing -> write; identical (line endings aside) -> reuse; different -> replace only after YES."""
    name = os.path.basename(target)
    if not os.path.exists(target):
        shutil.copyfile(new_path, target)
        out(f"  {name:32s} written")
        return "written"
    if same_content(new_path, target):
        out(f"  {name:32s} unchanged (reused)")
        return "reused"
    if confirm(f"{target} differs from the newly prepared file. Type YES to replace it: ") != "YES":
        raise PreparationError(f"{name} differs from the prepared data and was not replaced")
    shutil.copyfile(new_path, target)
    out(f"  {name:32s} REPLACED (confirmed)")
    return "replaced"


def prepare_files(excel_path, online_path, data_dir=DATA_DIR, confirm=input, out=print):
    """Section 9 step 2 (files): clean, Master Data, online file, 48 periodic groups."""
    tmp = tempfile.mkdtemp(prefix="prep_")
    try:
        clean_df, _ = run_cleaning(excel_path, os.path.join(tmp, "cleaning_counts.json"))
        result = prepare_all(clean_df)
        print_stats(result["stats"])
        if result["stats"]["periodic_groups"] != cfg.PERIODIC_GROUPS:
            raise PreparationError("the periodic data was not divided into 48 groups")
        written = write_outputs(result, tmp)
        out("Prepared files:")
        targets = {
            written["online"]: online_path,
            written["customers"]: os.path.join(data_dir, "customer_master_data.csv"),
            written["products"]: os.path.join(data_dir, "product_master_data.csv"),
            written["stats"]: os.path.join(data_dir, "preparation_stats.json"),
            os.path.join(tmp, "cleaning_counts.json"): os.path.join(data_dir, "cleaning_counts.json"),
        }
        outcome = {os.path.basename(t): sync_prepared_file(src, t, confirm, out) for src, t in targets.items()}
        return result, outcome
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ------------------------------------------------------------------ 2b. schema
def schema_state(conn, database):
    """'complete' (all 10 project tables), 'empty' (none) or 'partial'."""
    rows = db.fetch_all(conn, "SELECT LOWER(TABLE_NAME) FROM information_schema.TABLES "
                              "WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE'", (database,))
    present = {r[0].decode() if isinstance(r[0], (bytes, bytearray)) else r[0] for r in rows} & set(PROJECT_TABLES)
    if len(present) == len(PROJECT_TABLES):
        return "complete"
    return "empty" if not present else "partial"


def prepare_schema(settings, connect, confirm=input, out=print, verify=None, create=None):
    verify = verify or db.verify_schema
    create = create or db.run_sql_script
    server = connect({k: v for k, v in settings.items() if k != "database"})
    try:
        state = schema_state(server, settings["database"])
    finally:
        server.close()
    out(f"Schema in '{settings['database']}': {state}")
    if state == "partial":
        raise PreparationError("only some project tables exist; nothing was changed. Inspect the database, "
                               "then recreate it with: py Mesh-Join/database.py create")
    if state == "empty":
        if settings["database"] != db.DEFAULT_DATABASE:
            raise PreparationError(f"create_dw.sql creates '{db.DEFAULT_DATABASE}'; to use "
                                   f"'{settings['database']}' change its STEP 0 lines first (see the script header)")
        if confirm(f"Create the star schema and working tables in '{settings['database']}'? Type YES: ") != "YES":
            raise PreparationError("schema creation was not confirmed")
        if not create(settings, CREATE_SCRIPT):
            raise PreparationError("create_dw.sql did not complete")
    if not verify(settings):
        raise PreparationError("schema verification failed")


# ------------------------------------------------------------------ 2c. staging / reference tables
def staging_sources(result, data_dir=DATA_DIR):
    """Rows for staging_loader, built from the files just verified and the groups just prepared."""
    prepared = result["prepared"]
    first_day, last_day = prepared["event_time"].min().date(), prepared["event_time"].max().date()
    return {
        "customer_master_data": sl.rows_from_frame(sl.read_csv_as_text(os.path.join(data_dir, "customer_master_data.csv")),
                                                   cfg.CUSTOMER_MD_COLUMNS),
        "product_master_data": sl.rows_from_frame(sl.read_csv_as_text(os.path.join(data_dir, "product_master_data.csv")),
                                                  cfg.PRODUCT_MD_COLUMNS),
        "Dim_Store": sl.store_rows(),
        "Dim_Supplier": sl.supplier_rows(),
        "Dim_Time": time_rows(first_day, last_day),
        "periodic_sales_data": sl.periodic_rows(result["periodic"]),
    }


def load_staging(conn, sources, out=print):
    """staging_loader.load_table per table. A periodic table already in use (released rows) is checked, not reloaded."""
    out(f"Loading into '{conn.database if hasattr(conn, 'database') else 'database'}':")
    for table, columns in sl.TABLE_SPECS:
        rows = sources[table]
        if table == "periodic_sales_data":
            released = db.fetch_one(conn, "SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1")[0]
            if released:
                same = (sl.count_rows(conn, table) == len(rows) and
                        sl.canon_rows(sl.db_rows(conn, table, columns[:-1])) == sl.canon_rows(r[:-1] for r in rows))
                if not same:
                    raise PreparationError("periodic_sales_data is in use but differs from the prepared groups")
                out(f"  {table:22s} in use ({released:,} rows already released) - same rows, kept")
                continue
        if sl.load_table(conn, table, columns, rows) == "stop":
            raise PreparationError(f"{table} holds different data; nothing was changed")


# ------------------------------------------------------------------ 3. runtime
def build_runtime(settings, control, online_file, connect, live_cache=False):
    """Each thread gets its own connection. Returns (pipeline, connections).
    live_cache=True (main.py --live-cache, Section 16 bonus): Live results go through Live_Cache."""
    conns = {}
    try:
        conns["periodic"] = connect(settings)       # PeriodicThread: periodic_sales_data
        conns["reader"] = connect(settings)         # MeshJoinThread: Master Data partitions (disk buffer)
        conns["loader"] = connect(settings)         # MeshJoinThread: DWLoader + shed_table
        buffer = StreamBuffer(cfg.STREAM_BUFFER_LIMIT)
        join = MeshJoin(buffer,
                        MySQLPartitionReader(conns["reader"], "customer_master_data", cfg.CUSTOMER_MD_COLUMNS),
                        MySQLPartitionReader(conns["reader"], "product_master_data", cfg.PRODUCT_MD_COLUMNS))
        if live_cache:
            loader = DWLoader(MySQLWarehouse(conns["loader"], include_cache=True))
            pipeline = Pipeline(control, buffer, join, loader, MySQLShedStore(conns["loader"], include_cache=True),
                                MySQLStagingSource(conns["periodic"]), online_file, live_cache=True)
        else:                                       # unchanged direct-load path
            loader = DWLoader(MySQLWarehouse(conns["loader"]))
            pipeline = Pipeline(control, buffer, join, loader, MySQLShedStore(conns["loader"]),
                                MySQLStagingSource(conns["periodic"]), online_file)
        return pipeline, conns
    except Exception:
        close_all(conns)
        raise


def live_cache_statements(script_path=CREATE_SCRIPT):
    """The CREATE TABLE Live_Cache and its index, taken from create_dw.sql (one definition only)."""
    with open(script_path, encoding="utf-8") as f:
        stmts = db.split_sql_script(f.read())
    out = [s for s in stmts if s.startswith("CREATE TABLE Live_Cache") or s.startswith("CREATE INDEX ix_cache_transaction")]
    if len(out) != 2:
        raise PreparationError("create_dw.sql does not contain the Live_Cache definition")
    return out


def ensure_live_cache(settings, connect, confirm=input, out=print):
    """--live-cache: Live_Cache must exist. If it is missing, create ONLY that table, after the user types
    the database name. No other table is touched."""
    conn = connect(settings)
    try:
        present = db.fetch_one(conn, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s "
                                     "AND LOWER(TABLE_NAME) = 'live_cache'", (settings["database"],))[0]
        if present:
            out(f"Live_Cache present in '{settings['database']}'.")
            return "present"
        name = db.fetch_one(conn, "SELECT DATABASE()")[0]
        name = name.decode() if isinstance(name, (bytes, bytearray)) else name
        if name != settings["database"]:
            raise PreparationError(f"connected to {name!r}, expected {settings['database']!r}")
        answer = confirm(f"--live-cache needs the table Live_Cache, which '{name}' does not have. Type the database "
                         f"name '{name}' to create ONLY that table (nothing else is changed): ").strip()
        if answer != name:
            raise PreparationError("Live_Cache was not created (database name not confirmed)")
        cur = conn.cursor()
        for s in live_cache_statements():
            cur.execute(s)
        conn.commit()
        cur.close()
        out(f"Live_Cache created in '{name}'.")
        return "created"
    finally:
        conn.close()


def close_all(conns):
    for c in conns.values():
        try:
            c.close()
        except Exception:  # noqa: BLE001
            pass


class Watcher(threading.Thread):
    """Prints thread errors and 'all data loaded' once, while the user types commands."""

    def __init__(self, pipeline, out=print, every=2.0):
        super().__init__(name="Watcher", daemon=True)
        self.pipeline, self.out, self.every = pipeline, out, every
        self.stop = threading.Event()
        self.reported, self.all_loaded_said = set(), False

    def check(self):
        for e in self.pipeline.errors():
            if e not in self.reported:
                self.reported.add(e)
                self.out(f"\n*** ERROR: {e}\n*** Type quit: accepted records are drained; the rest is recovered at the next start.")
        if not self.all_loaded_said and self.pipeline.all_data_loaded():
            self.all_loaded_said = True
            extra = " and Live_Cache is empty" if getattr(self.pipeline, "live_cache", False) else ""
            self.out(f"\n*** All online and periodic transactions have been loaded and no shed rows remain{extra}. "
                     "Type quit to close.")

    def run(self):
        while not self.stop.wait(self.every):
            self.check()


def command_loop(control, read=input, out=print):
    """Accept commands until quit (or end of input). Returns when quit was requested."""
    out("Commands: online | periodic | both | peak | non-peak | status | quit | speed <peak|non-peak> <t/s>")
    while True:
        try:
            text = read("> ")
        except (EOFError, KeyboardInterrupt):
            out("quit")
            text = "quit"
        message, quit_requested = control.handle_command(text)
        if message:
            out(message)
        if quit_requested:
            return


def final_report(pipeline, shed_totals, out=print):
    snap = pipeline.snapshot()
    errors = pipeline.errors()
    out("-" * 70)
    out(f"online records sent {snap['online_sent']:,} (skipped as already loaded {snap['online_skipped_loaded']:,}) | "
        f"periodic groups released {snap['groups_released']}/48 | facts loaded this run {snap.get('facts_loaded', 0):,} | "
        f"unmatched {snap.get('unmatched', 0):,}")
    if shed_totals is not None:
        out(f"shed in peak {shed_totals['shed_peak']:,} | shed in non-peak {shed_totals['shed_non_peak']:,} | "
            f"recovered {shed_totals['recovered']:,} | still on the shed disk {snap.get('shed_pending', 0):,}")
    if snap.get("live_cache"):
        out(f"Live_Cache (Section 16 bonus): cached this run {snap.get('cache_inserted', 0):,} | copied to Fact_Sales "
            f"{snap.get('cache_flushed', 0):,} | still waiting in Live_Cache {snap.get('cache_pending', 0):,} | "
            f"facts in Fact_Sales {snap.get('facts_in_dw', 0):,}")
    if errors:
        out("RUN STOPPED WITH ERRORS - not completed:")
        for e in errors:
            out(f"  - {e}")
        out("Start the program again: loaded facts are skipped and unfinished records are recovered.")
        return 1
    if pipeline.all_data_loaded():
        out("RUN COMPLETED: all transactions are in the DW and no shed rows remain"
            + (" and Live_Cache is empty." if snap.get("live_cache") else "."))
    else:
        out("Program closed before all data was loaded. Start it again to continue "
            "(already loaded facts are skipped; shed rows stay on disk for non-peak recovery"
            + ("; Live rows stay in Live_Cache until a non-peak period)." if snap.get("live_cache") else ")."))
    return 0


# ------------------------------------------------------------------ main
def main(argv=None, ask=input, secret=getpass.getpass, out=print, connect=None, read_command=None):
    connect = connect or db.connect
    options = parse_run_options(argv)
    out("DS3003/DS3004 retail DW - near-real-time (online) and periodic ETL with MESHJOIN")
    settings, paths = ask_settings(ask, secret)
    problems = validate_settings(settings, paths)
    if problems:
        for p in problems:
            out(f"ERROR: {p}")
        return 2

    try:
        out("=" * 70 + "\nPREPARATION (Section 9, step 2)")
        result, _ = prepare_files(paths["excel"], paths["online_file"], confirm=ask, out=out)
        prepare_schema(settings, connect, confirm=ask, out=out)
        if options.live_cache:
            ensure_live_cache(settings, connect, confirm=ask, out=out)
        prep = connect(settings)
        try:
            load_staging(prep, staging_sources(result), out=out)
        finally:
            prep.close()
    except (PreparationError, db.MySQLError, OSError, ValueError, RuntimeError) as e:
        out(f"PREPARATION FAILED: {e}\nNo thread was started.")
        return 1

    control = RunControl(options.peak, options.non_peak, options.hour_seconds, form="both", speed_mode=options.mode)
    try:
        runtime_args = (settings, control, paths["online_file"], connect)
        pipeline, conns = (build_runtime(*runtime_args, live_cache=True) if options.live_cache
                           else build_runtime(*runtime_args))
    except (db.MySQLError, RuntimeError, OSError, ValueError) as e:
        out(f"STARTUP FAILED: {e}\nNo thread was started.")
        return 1

    out("=" * 70 + "\nRUN SETTINGS")
    out(control.startup_text())
    if options.live_cache:
        out("Load into the DW (Section 16 bonus, --live-cache): Live (online) results wait in Live_Cache and are "
            "copied into Fact_Sales during non-peak mode; periodic results load directly into Fact_Sales.")
    else:
        out("Load into the DW: Live (online) results are inserted directly into Fact_Sales (Section 16 bonus not used).")
    out(pipeline.restart_summary())
    watcher = Watcher(pipeline, out)
    shed_totals = None
    status_writer = None
    if getattr(options, "status_file", None):          # optional monitoring only; off by default
        from status_writer import StatusWriter, final_state
        status_writer = StatusWriter(options.status_file, control, pipeline, settings["database"],
                                     live_cache=options.live_cache)
        out(f"Monitoring: status written every {status_writer.interval:g} s to {status_writer.path}")
    try:
        pipeline.start()
        watcher.start()
        if status_writer:
            status_writer.start()
        out("Threads started: OnlineThread, PeriodicThread, MeshJoinThread.")
        command_loop(control, read_command or ask, out)
        out("Stopping producers, draining MESHJOIN and loading the remaining records ...")
    finally:
        watcher.stop.set()
        pipeline.shutdown()
        if status_writer:
            status_writer.finish(final_state(pipeline))
        try:
            shed_totals = MySQLShedStore(conns["loader"]).totals()
        except Exception as e:  # noqa: BLE001
            out(f"(shed totals unavailable: {e})")
        close_all(conns)
    code = final_report(pipeline, shed_totals, out)
    out("All database connections closed.")
    return code


if __name__ == "__main__":
    sys.exit(main())
