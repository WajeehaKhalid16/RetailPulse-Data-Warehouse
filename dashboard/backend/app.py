"""
RetailPulse dashboard API - read only.

Only GET endpoints. Every response names the fixed database and when its data was computed. No endpoint
starts, stops or controls the pipeline, and no credentials are ever returned.
"""

import os
import threading
import time
from datetime import datetime

from fastapi import FastAPI
from fastapi.responses import JSONResponse

import queries
from readonly_db import DatabaseUnavailable, ReadOnlyViolation
from status_reader import read_status


def _now():
    return datetime.now().astimezone().isoformat(timespec="seconds")


class TTLCache:
    """Small result cache so repeated refreshes do not re-run the same aggregate queries."""

    def __init__(self):
        self._data, self._lock = {}, threading.Lock()

    def get(self, key, ttl, compute):
        with self._lock:
            hit = self._data.get(key)
            if hit and time.time() - hit[0] < ttl:
                return hit[1], hit[2], True
        value = compute()
        stamp = _now()
        with self._lock:
            self._data[key] = (time.time(), value, stamp)
        return value, stamp, False


def create_app(db, analytics, status_path, project_dir, protected=None, ttl=None):
    """db: ReadOnlyDB (fixed database). analytics: AnalyticsCache. protected: optional ProtectedSnapshot."""
    ttl = {"overview": 15.0, "pipeline": 4.0, "shedding": 15.0, "warehouse": 30.0, **(ttl or {})}
    app = FastAPI(title="RetailPulse | Data Warehouse Monitoring API", docs_url=None, redoc_url=None, openapi_url=None)
    cache = TTLCache()

    def meta(computed_at=None, cached=False):
        return {"database": db.database, "read_only": True, "generated_at": _now(),
                "computed_at": computed_at or _now(), "served_from_cache": cached}

    def guarded(key, compute):
        try:
            value, stamp, cached = cache.get(key, ttl[key], compute)
            return {"meta": meta(stamp, cached), "data": value}
        except ReadOnlyViolation as e:
            return JSONResponse(status_code=500, content={"error": f"Blocked non-read-only query: {e}", "meta": meta()})
        except DatabaseUnavailable as e:
            return JSONResponse(status_code=503, content={
                "error": "Database connection failed", "detail": str(e)[:300], "meta": meta()})

    def pipeline_status():
        return read_status(status_path, db.database)

    @app.get("/api/health")
    def health():
        status = pipeline_status()
        try:
            info = db.check()
            return {"meta": meta(), "data": {"database_connected": True, **info,
                                             "pipeline_state": status["state"], "pipeline_message": status["message"]}}
        except (DatabaseUnavailable, ReadOnlyViolation) as e:
            return JSONResponse(status_code=503, content={
                "error": "Database connection failed", "detail": str(e)[:300], "meta": meta(),
                "data": {"database_connected": False, "pipeline_state": status["state"]}})

    @app.get("/api/overview")
    def overview():
        out = guarded("overview", lambda: queries.overview(db))
        if isinstance(out, dict):
            out["pipeline"] = pipeline_status()
        return out

    @app.get("/api/pipeline")
    def pipeline():
        out = guarded("pipeline", lambda: queries.pipeline_db(db, project_dir))
        if isinstance(out, dict):
            out["pipeline"] = pipeline_status()
        return out

    @app.get("/api/shedding")
    def shedding():
        out = guarded("shedding", lambda: queries.shedding(db))
        if isinstance(out, dict):
            out["pipeline"] = pipeline_status()
        return out

    @app.get("/api/warehouse")
    def warehouse():
        return guarded("warehouse", lambda: queries.warehouse(db))

    @app.get("/api/analytics")
    def analytics_results(refresh: int = 0):
        started = analytics.start(force=bool(refresh))
        snap = analytics.snapshot()
        return {"meta": meta(snap["oldest_computed_at"], cached=not started), "data": snap}

    @app.get("/api/verify/protected")
    def verify_protected():
        if protected is None:
            return {"meta": meta(), "data": {"available": False,
                                             "message": "Start the API with --verify-protected to enable this check."}}
        return {"meta": meta(), "data": {"available": True, **protected.compare()}}

    return app


class ProtectedSnapshot:
    """Row counts of every table in the protected databases, taken with read-only sessions at API start,
    and compared with fresh read-only counts on request. Used to prove the dashboard changed nothing."""

    def __init__(self, databases):
        self.databases = databases                       # {name: ReadOnlyDB or None}
        self.taken_at = _now()
        self.before = {name: self._counts(d) for name, d in databases.items()}

    @staticmethod
    def _counts(d):
        if d is None:
            return None
        try:
            names = [r["name"] for r in d.rows("SELECT TABLE_NAME AS name FROM information_schema.TABLES "
                                               "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME")]
            counts = {n: int(d.scalar(f"SELECT COUNT(*) FROM `{n}`")) for n in names}
            views = [r["name"] for r in d.rows("SELECT TABLE_NAME AS name FROM information_schema.VIEWS "
                                               "WHERE TABLE_SCHEMA = DATABASE() ORDER BY TABLE_NAME")]
            return {"tables": counts, "views": views}
        except DatabaseUnavailable:
            return None

    def compare(self):
        result = {}
        for name, d in self.databases.items():
            now = self._counts(d)
            result[name] = {"available": self.before[name] is not None, "unchanged": now == self.before[name],
                            "before": self.before[name], "now": now}
        return {"taken_at": self.taken_at, "checked_at": _now(), "databases": result,
                "all_unchanged": all(v["unchanged"] for v in result.values())}


PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
