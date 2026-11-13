"""
Run the REAL pipeline program (Mesh-Join/main.py) against the demo database only, with --status-file,
for a short, bounded live demonstration.

    py dashboard/demo/run_demo_pipeline.py                 scripted: peak 90 s -> non-peak 60 s -> quit
    py dashboard/demo/run_demo_pipeline.py --interactive   you type the commands (peak, non-peak, status, quit ...)
    py dashboard/demo/run_demo_pipeline.py --live-cache    same, with the Section 16 Live_Cache mode

The database name is fixed to retail_dw_dashboard_demo (it cannot be typed), every other start-up answer
is the default, and any confirmation prompt of main.py is answered "NO" automatically, so no file or table
can be replaced. Only the password is asked. Each run continues where the previous one stopped; run
setup_demo_db.py again to start from an empty demo database.
"""
import argparse
import sys
import time

from demo_common import DEMO_DB, STATUS_FILE, ProtectedCheck, ask_connection, assert_demo, db

import main as pipeline_main  # noqa: E402  (Mesh-Join/main.py, unchanged)


def main():
    p = argparse.ArgumentParser(description="Bounded live demo of the pipeline on retail_dw_dashboard_demo")
    p.add_argument("--peak-seconds", type=float, default=90, help="seconds in peak mode before switching (default 90)")
    p.add_argument("--non-peak-seconds", type=float, default=60, help="seconds in non-peak mode before quit (default 60)")
    p.add_argument("--hour-seconds", type=float, default=15, help="real seconds per simulated hour (default 15)")
    p.add_argument("--interactive", action="store_true", help="type the commands yourself instead of the script")
    p.add_argument("--live-cache", action="store_true", help="Section 16 bonus: Live results go through Live_Cache")
    args = p.parse_args()
    assert_demo(DEMO_DB)
    base = ask_connection()
    print("Protected databases before:")
    guard = ProtectedCheck(base)

    answers = {"MySQL host": base["host"], "MySQL port": str(base["port"]), "Database name": DEMO_DB,
               "MySQL user name": base["user"], "Path of the online file": "", "Path of the source file": ""}

    def auto_ask(prompt=""):
        for start, value in answers.items():
            if prompt.startswith(start):
                return value
        print(f"{prompt}NO   (answered automatically: the demo never replaces or creates anything)")
        return "NO"

    script = iter([(args.peak_seconds, "non-peak"), (args.non_peak_seconds, "status"), (0, "quit")])

    def scripted(prompt=""):
        wait, command = next(script, (0, "quit"))
        if wait:
            print(f"[demo] next command '{command}' in {wait:g} s - watch the dashboard (Live Pipeline page)")
            time.sleep(wait)
        print(f"> {command}")
        return command

    argv = ["--status-file", STATUS_FILE, "--hour-seconds", str(args.hour_seconds), "--mode", "peak"]
    if args.live_cache:
        argv.append("--live-cache")
    code = pipeline_main.main(argv, ask=auto_ask, secret=lambda prompt: base["password"],
                              read_command=input if args.interactive else scripted)
    print("=" * 70 + "\nProtected databases after:")
    unchanged = guard.verify()
    print("DEMO RUN:", "finished" if code == 0 else f"ended with code {code}", "| protected databases",
          "UNCHANGED" if unchanged else "CHANGED - investigate")
    return 0 if code == 0 and unchanged else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except db.MySQLError as e:
        print(f"MySQL ERROR: {e}")
        sys.exit(1)
