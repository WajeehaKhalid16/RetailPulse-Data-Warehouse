"""
Reads the optional pipeline status file written by  main.py --status-file  (read only; never writes).

Displayed state:
  running        - the file says "running" and was written recently
  completed / stopped / error - the final state the pipeline wrote when it exited
  stopped        - the file says "running" but is stale (the pipeline is not running now)
  not_available  - no status file (the pipeline was not started with --status-file)
"""

import json
import os
import time

FRESH_SECONDS = 10.0


def read_status(path, dashboard_database, now=None):
    now = time.time() if now is None else now
    base = {"source": "status file written by main.py --status-file", "path_name": os.path.basename(path or "")}
    if not path or not os.path.isfile(path):
        return {**base, "available": False, "state": "not_available", "is_running": False,
                "message": "No pipeline status file. Start the pipeline with --status-file to see live metrics."}
    try:
        with open(path, encoding="utf-8") as f:
            doc = json.load(f)
    except (OSError, ValueError) as e:
        return {**base, "available": False, "state": "not_available", "is_running": False,
                "message": f"Status file could not be read: {type(e).__name__}"}
    written = float(doc.get("written_at_epoch") or 0)
    age = max(0.0, now - written)
    fresh_limit = max(FRESH_SECONDS, 3 * float(doc.get("interval_seconds") or 2))
    file_state = doc.get("state", "unknown")
    if file_state == "running":
        if age <= fresh_limit:
            state, message = "running", "Pipeline is running (live values)."
        else:
            state, message = "stopped", ("Pipeline is not running: the last status update is old and no final "
                                         "state was written. Values are from the last update.")
    else:
        state = file_state if file_state in ("completed", "stopped", "error") else "stopped"
        message = {"completed": "Last run completed: all data loaded. Values are from the end of that run.",
                   "error": "Last run stopped with an error. Values are from the end of that run."}.get(
            state, "Pipeline is stopped. Values are from the end of the last run.")
    doc.pop("pid", None)
    return {**base, "available": True, "state": state, "is_running": state == "running", "message": message,
            "age_seconds": round(age, 1), "written_at": doc.get("written_at"), "started_at": doc.get("started_at"),
            "database_matches": doc.get("database") == dashboard_database, "status": doc}
