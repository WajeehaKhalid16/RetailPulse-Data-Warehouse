"""
pipeline.py
Wires the three threads together (assignment Section 9, steps 3-5) for main.py (Phase 8):

    pipeline = Pipeline(control, buffer, join, loader, shed_store, staging, online_csv)
    pipeline.start()                     # restart checks, then MeshJoinThread, OnlineThread, PeriodicThread
    ... control.handle_command(text) ...  # status uses pipeline.snapshot()
    pipeline.shutdown()                  # quit: stop producers -> drain -> load -> threads end

Each thread must be given its own MySQL connection by main.py (connections are not shared between
threads): PeriodicThread -> staging, MeshJoinThread -> join's partition readers, loader and
shed_store (used only by MeshJoinThread, one after another).

Restart checks (decision D6) run before any thread starts; see load_shedding.py.
"""

from meshjoin import periodic_record
from meshjoin_thread import MeshJoinThread
from online_thread import OnlineThread
from periodic_thread import PeriodicThread


def startup_reconciliation(shed_store):
    """Idempotent restart checks. Returns what was found; changes only shed_table flags."""
    marked, reset = shed_store.resync_flags()
    orphans = shed_store.orphan_released_rows()
    loaded_online = shed_store.loaded_online_ids()
    return {"shed_marked_recovered": marked, "shed_reset_to_pending": reset,
            "orphan_periodic_rows": orphans, "loaded_online_ids": loaded_online}


class Pipeline:
    def __init__(self, control, buffer, join, loader, shed_store, staging, online_csv, clock=None,
                 idle_wait=0.05, retry_wait=1.0):
        self.control, self.buffer = control, buffer
        self.restart = startup_reconciliation(shed_store)
        self.meshjoin_thread = MeshJoinThread(control, buffer, join, loader, shed_store, clock=clock,
                                              idle_wait=idle_wait, retry_wait=retry_wait)
        self.online_thread = OnlineThread(control, buffer, online_csv,
                                          already_loaded=self.restart["loaded_online_ids"], clock=clock)
        self.periodic_thread = PeriodicThread(control, staging, self.meshjoin_thread.submit_periodic, clock=clock,
                                              groups_released_before=staging.released_group_count())
        control.status_provider = self.snapshot
        self.started = False

    def restart_summary(self):
        r = self.restart
        return (f"restart checks: {len(r['loaded_online_ids']):,} online lines already loaded (skipped), "
                f"{len(r['orphan_periodic_rows']):,} released periodic rows offered again, "
                f"{r['shed_marked_recovered']:,} shed rows marked recovered, {r['shed_reset_to_pending']:,} reset to pending")

    def start(self):
        self.meshjoin_thread.start()
        orphans = [periodic_record(row) for row in self.restart["orphan_periodic_rows"]]
        if orphans:
            self.meshjoin_thread.submit_periodic(orphans)      # before any new group is released
        self.online_thread.start()
        self.periodic_thread.start()
        self.started = True

    def shutdown(self, timeout=None):
        """Graceful quit: producers stop, everything accepted is joined and loaded, then all threads end."""
        self.control.request_stop()
        if self.started:
            self.online_thread.join(timeout)
            self.periodic_thread.join(timeout)
            self.meshjoin_thread.request_drain()
            self.meshjoin_thread.join(timeout)
        return self.snapshot()

    def errors(self):
        return [e for e in (self.online_thread.error, self.periodic_thread.error, self.meshjoin_thread.error) if e]

    def all_data_loaded(self):
        """Online file finished, all 48 groups released, nothing in memory, nothing left on the shed disk."""
        mj = self.meshjoin_thread.snapshot()
        return (self.online_thread.end_of_file and self.periodic_thread.all_released
                and self.meshjoin_thread.drained() and mj.get("shed_pending", 0) == 0)

    def snapshot(self):
        snap = self.meshjoin_thread.snapshot()
        snap["buffer"] = self.buffer.counts()
        snap["online_sent"] = self.online_thread.sent
        snap["online_skipped_loaded"] = self.online_thread.skipped_loaded
        snap["groups_released"] = self.periodic_thread.groups_released
        snap["periodic_records_released"] = self.periodic_thread.records_released
        errors = self.errors()
        snap["error"] = "; ".join(errors) if errors else None
        return snap
