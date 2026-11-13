"""
periodic_thread.py
PeriodicThread (assignment Sections 4.4 and 5.3): activates once every simulated hour, extracts the
next periodic group from the staging table periodic_sales_data and submits it to MeshJoinThread,
which admits it into the stream buffer (and, in peak mode, sheds what does not fit - decision D3).
PeriodicThread itself contains no shedding policy.

  * Group 0 may be extracted as soon as the program starts; every later group waits for the next
    hour tick (hour = control.hour_seconds, 60 s by default).
  * A group is selected and marked released = 1 in ONE transaction, so it is never extracted twice.
  * In online-only mode a tick extracts nothing; when periodic processing resumes the next group
    comes at the next scheduled tick - missed ticks are skipped, never released in a burst (D5).
  * Each record is flagged Periodic / PERIODIC with source_record_id 'PE-<staging_id>'.
"""

import threading

from load_shedding import STAGING_COLUMNS
from meshjoin import periodic_record
from run_control import RealClock


def _text(v):
    return v.decode("utf-8") if isinstance(v, (bytes, bytearray)) else v


class MySQLStagingSource:
    """periodic_sales_data access for PeriodicThread (its own connection)."""

    def __init__(self, conn):
        self.conn = conn

    def _one(self, sql, params=()):
        self.conn.rollback()
        cur = self.conn.cursor()
        try:
            cur.execute(sql, params)
            return cur.fetchone()[0]
        finally:
            cur.close()

    def next_unreleased_hour(self):
        return self._one("SELECT MIN(release_hour) FROM periodic_sales_data WHERE released = 0")

    def unreleased_count(self):
        """Periodic rows still waiting in the staging table (not yet released)."""
        return self._one("SELECT COUNT(*) FROM periodic_sales_data WHERE released = 0")

    def released_group_count(self):
        return self._one("SELECT COUNT(DISTINCT release_hour) FROM periodic_sales_data WHERE released = 1")

    def release_group(self, hour):
        """Select the group's unreleased rows and mark them released, in one transaction."""
        self.conn.rollback()
        cur = self.conn.cursor()
        try:
            cur.execute(f"SELECT {', '.join(STAGING_COLUMNS)} FROM periodic_sales_data "
                        "WHERE release_hour = %s AND released = 0 ORDER BY staging_id FOR UPDATE", (hour,))
            rows = [dict(zip(STAGING_COLUMNS, (_text(v) for v in r))) for r in cur.fetchall()]
            cur.execute("UPDATE periodic_sales_data SET released = 1, released_at = NOW(3) "
                        "WHERE release_hour = %s AND released = 0", (hour,))
            if cur.rowcount != len(rows):
                raise RuntimeError(f"group {hour}: selected {len(rows)} rows but marked {cur.rowcount}")
            self.conn.commit()
            return rows
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()


def next_tick_after(last_tick, now, hour_seconds):
    """The next scheduled tick strictly after `now`; missed ticks are skipped (no catch-up burst)."""
    tick = last_tick + hour_seconds
    while tick <= now:
        tick += hour_seconds
    return tick


class PeriodicThread(threading.Thread):
    def __init__(self, control, staging, submit, clock=None, groups_released_before=0):
        super().__init__(name="PeriodicThread", daemon=True)
        self.control, self.staging, self.submit = control, staging, submit
        self.clock = clock or RealClock()
        self.groups_released = groups_released_before
        self.records_released = 0
        self.ticks = 0
        self.skipped_ticks = 0
        self.release_log = []          # (clock time, group number, records in the group)
        self.all_released = False
        self.error = None
        self.done = threading.Event()

    def tick(self):
        """One hourly activation: extract and submit the next group if allowed. Returns the group number."""
        self.ticks += 1
        if not self.control.periodic_allowed():
            self.skipped_ticks += 1
            return None
        hour = self.staging.next_unreleased_hour()
        if hour is None:
            self.all_released = True
            return None
        rows = self.staging.release_group(hour)
        records = [periodic_record(r) for r in rows]
        self.groups_released += 1
        self.records_released += len(records)
        self.release_log.append((self.clock.now(), hour, len(records)))
        self.submit(records)
        return hour

    def _sleep_until(self, when):
        while not self.control.stop_producers.is_set():
            remaining = when - self.clock.now()
            if remaining <= 0:
                return True
            self.clock.sleep(min(remaining, 0.1))
        return False

    def run(self):
        try:
            tick_time = self.clock.now()               # group 0 may be extracted at start
            while not self.control.stop_producers.is_set():
                self.tick()
                if self.all_released:
                    break
                tick_time = next_tick_after(tick_time, self.clock.now(), self.control.hour_seconds)
                if not self._sleep_until(tick_time):
                    break
        except Exception as e:  # noqa: BLE001 - reported in status; the program stops safely
            self.error = f"PeriodicThread: {e}"
            self.control.request_stop()
        finally:
            self.done.set()
