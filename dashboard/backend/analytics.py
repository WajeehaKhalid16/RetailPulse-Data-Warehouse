"""
Business analytics for the dashboard: runs the project's own OLAP statements from
Queries-DW/olap_queries.sql (read only) and caches the results.

  * The statements are taken from the script as written (the leading "use retail_dw" line is skipped; the
    dashboard's connection already points at its fixed database).
  * Q20: the dashboard never creates or drops the view. If STORE_QUARTERLY_SALES exists, the script's own
    SELECT on the view is run; otherwise the SELECT inside the script's CREATE VIEW statement is run directly.
  * Heavy queries (Q16 builds about nine million product pairs on the full data) run in a background
    thread on a separate read-only connection; results are kept with their "computed at" time and are
    recomputed only on request or when older than the TTL.
"""

import os
import re
import sys
import threading
import time
from datetime import datetime

MAX_ROWS = 400      # rows returned to the browser per query (the total row count is always reported)

CATALOG = {
    "Q1": "Top 5 products by revenue on weekdays and weekends, monthly drill-down",
    "Q2": "Purchase amount by gender and age group, by city category",
    "Q4": "Purchases by gender and age group per quarter",
    "Q7": "Average purchase amount by years in city and gender",
    "Q9": "Month-over-month sales growth by product category",
    "Q10": "Weekend vs weekday sales by age group",
    "Q12": "Quarterly store revenue growth",
    "Q14": "Seasonal product sales",
    "Q16": "Top 5 product pairs bought together (distinct carts)",
    "Q19": "High revenue spikes (days above twice the product's average)",
    "Q20": "Quarterly sales by store (STORE_QUARTERLY_SALES)",
}


def load_statements(sql_file, project_dir):
    """{Qn: SQL} from olap_queries.sql. Uses the project's own script splitter (read only)."""
    mesh = os.path.join(project_dir, "Mesh-Join")
    if mesh not in sys.path:
        sys.path.insert(0, mesh)
    from database import split_sql_script
    with open(sql_file, encoding="utf-8") as f:
        stmts = [s for s in split_sql_script(f.read()) if not s.lower().startswith("use ")]
    if len(stmts) != 22:
        raise ValueError(f"expected 22 statements in {os.path.basename(sql_file)}, found {len(stmts)}")
    out = {f"Q{i + 1}": stmts[i] for i in range(19)}
    create = " ".join(stmts[20].split())
    if not create.lower().startswith("create view store_quarterly_sales as select "):
        raise ValueError("unexpected Q20 view definition")
    out["Q20_view_select"] = stmts[21]
    out["Q20_definition"] = re.split(r"\bas\b", create, maxsplit=1, flags=re.I)[1].strip() + " order by store_name, year, quarter"
    return out


class AnalyticsCache:
    def __init__(self, db, statements, ttl_seconds=300.0, ids=None):
        self.db, self.statements, self.ttl = db, statements, ttl_seconds
        self.ids = list(ids or CATALOG)
        self._lock = threading.Lock()
        self._entries = {q: {"id": q, "title": CATALOG.get(q, q), "status": "pending"} for q in self.ids}
        self._worker = None
        self.runs = 0

    def _sql_for(self, qid):
        if qid != "Q20":
            return self.statements[qid], "olap_queries.sql " + qid
        if self.db.view_exists("store_quarterly_sales"):
            return self.statements["Q20_view_select"], "olap_queries.sql Q20: SELECT on the existing view"
        return self.statements["Q20_definition"], ("olap_queries.sql Q20: the view is not present in this database, "
                                                   "so the SELECT of its definition is run directly (nothing is created)")

    def _compute(self):
        for qid in self.ids:
            with self._lock:
                self._entries[qid] = {**self._entries[qid], "status": "computing"}
            started = time.time()
            try:
                sql, source = self._sql_for(qid)
                columns, rows = self.db.query(sql)
                entry = {"id": qid, "title": CATALOG.get(qid, qid), "status": "ready", "source": source,
                         "columns": columns, "rows": [list(r) for r in rows[:MAX_ROWS]], "total_rows": len(rows),
                         "truncated": len(rows) > MAX_ROWS, "duration_seconds": round(time.time() - started, 2),
                         "computed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                         "computed_at_epoch": time.time()}
            except Exception as e:  # noqa: BLE001
                entry = {"id": qid, "title": CATALOG.get(qid, qid), "status": "error",
                         "message": f"{type(e).__name__}: {str(e)[:200]}",
                         "computed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                         "computed_at_epoch": time.time()}
            with self._lock:
                self._entries[qid] = entry
        with self._lock:
            self.runs += 1

    def _running(self):
        return self._worker is not None and self._worker.is_alive()

    def start(self, force=False):
        """Start a (re)computation unless one is running. Returns True if a run was started."""
        with self._lock:
            if self._running():
                return False
            if not force and self.runs:
                oldest = min((e.get("computed_at_epoch", 0) for e in self._entries.values()), default=0)
                if time.time() - oldest < self.ttl:
                    return False
            self._worker = threading.Thread(target=self._compute, name="AnalyticsWorker", daemon=True)
            self._worker.start()
            return True

    def wait(self, timeout=None):
        if self._worker is not None:
            self._worker.join(timeout)

    def snapshot(self):
        with self._lock:
            entries = {q: dict(e) for q, e in self._entries.items()}
            running = self._running()
        ready = [e for e in entries.values() if e["status"] == "ready"]
        return {"queries": entries, "computing": running, "ready": len(ready), "total": len(entries),
                "ttl_seconds": self.ttl,
                "oldest_computed_at": min((e["computed_at"] for e in ready), default=None),
                "source_file": "Queries-DW/olap_queries.sql"}
