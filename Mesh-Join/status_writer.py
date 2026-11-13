"""
status_writer.py
Optional monitoring output (only with  main.py --status-file <path>).

A small background thread writes the pipeline's status snapshot (the same values the `status` command
prints) to a JSON file every few seconds, so a separate read-only dashboard can show them.

  * It only READS in-memory values (pipeline.snapshot(), RunControl); it never changes processing.
  * Writes are atomic: the JSON goes to a temporary file that then replaces the status file.
  * Any error while writing is swallowed - monitoring must never disturb the pipeline.
  * On exit a final state is written: "completed", "stopped" or "error".
  * No credentials are written (only the database name).
"""

import json
import os
import threading
import time
from datetime import datetime

SCHEMA_VERSION = 1
DEFAULT_INTERVAL = 2.0


def _now():
    return datetime.now().astimezone().isoformat(timespec="seconds")


class StatusWriter(threading.Thread):
    def __init__(self, path, control, pipeline, database, live_cache=False, interval=DEFAULT_INTERVAL):
        super().__init__(name="StatusWriter", daemon=True)
        self.path = os.path.abspath(path)
        self.control, self.pipeline = control, pipeline
        self.database, self.live_cache, self.interval = database, bool(live_cache), interval
        self.started_at = _now()
        self.writes = 0
        self.last_error = None
        self._halt = threading.Event()
        self._write_lock = threading.Lock()

    def build(self, state):
        """The status document. Reads only."""
        snap = self.pipeline.snapshot()
        speeds = self.control.speeds()
        return {
            "schema": SCHEMA_VERSION,
            "state": state,                                  # running | completed | stopped | error
            "written_at": _now(),
            "written_at_epoch": time.time(),
            "started_at": self.started_at,
            "interval_seconds": self.interval,
            "pid": os.getpid(),
            "database": self.database,
            "load_mode": "live_cache" if self.live_cache else "direct",
            "form_mode": self.control.form,                  # online | periodic | both
            "arrival_mode": self.control.speed_mode,         # peak | non-peak
            "current_speed": self.control.current_speed(),
            "peak_speed": speeds["peak"],
            "non_peak_speed": speeds["non-peak"],
            "hour_seconds": self.control.hour_seconds,
            "all_data_loaded": bool(self.pipeline.all_data_loaded()),
            "snapshot": snap,
        }

    def write(self, state="running"):
        """Atomic write. Returns True on success; never raises."""
        with self._write_lock:
            try:
                doc = self.build(state)
                folder = os.path.dirname(self.path)
                if folder:
                    os.makedirs(folder, exist_ok=True)
                tmp = f"{self.path}.{os.getpid()}.tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(doc, f, default=str)
                    f.flush()
                    os.fsync(f.fileno())
                for attempt in range(5):                     # Windows: a reader may hold the file briefly
                    try:
                        os.replace(tmp, self.path)
                        break
                    except PermissionError:
                        if attempt == 4:
                            raise
                        time.sleep(0.05)
                self.writes += 1
                self.last_error = None
                return True
            except Exception as e:  # noqa: BLE001 - monitoring must never disturb the pipeline
                self.last_error = str(e)
                return False

    def run(self):
        self.write("running")
        while not self._halt.wait(self.interval):
            self.write("running")

    def finish(self, state):
        """Stop the periodic writes and write the final state (completed / stopped / error)."""
        self._halt.set()
        if self.is_alive():
            self.join(timeout=self.interval + 2)
        return self.write(state)


def final_state(pipeline):
    if pipeline.errors():
        return "error"
    return "completed" if pipeline.all_data_loaded() else "stopped"
