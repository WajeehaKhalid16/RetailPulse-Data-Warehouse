"""
meshjoin_thread.py
MeshJoinThread (assignment Section 4.4): "implements MESHJOIN and the load shedding modules".
It is the ONLY thread that runs MESHJOIN (meshjoin.MeshJoin, unchanged) and calls the DW loader
(dw_loader.DWLoader, unchanged).

One loop iteration:
  1. Admit the periodic group submitted by PeriodicThread into the periodic lane, as far as the
     stream buffer has room. If records are left and the buffer is full: in PEAK mode they are shed
     (written to shed_table first, then dropped from memory); in NON-PEAK mode they wait for the
     next iteration. Online records are never shed (they never pass through here).
  2. One MESHJOIN iteration (join.step()): takes online first, then periodic, then recovered.
  3. Load the completed records with DWLoader (one transaction per batch); log unmatched ones.
     Shed rows whose facts are now committed are marked recovered (decision D6).
  4. Recovery: in non-peak mode (not online-only, no periodic group waiting, not draining) the
     oldest shed rows are put into the recovered lane, as many as the buffer has room for.

Only one submitted periodic group is held at a time (no second large queue): PeriodicThread waits
until the previous group has been fully admitted or shed before it can submit the next one.

Quit (drain): producers are stopped first; then this thread admits the rest of any submitted
group (no shedding while draining), runs MESHJOIN until the buffer and H are empty, loads
everything, and ends. Shed rows still on disk stay there for the next run.
"""

import threading
from collections import deque

from dw_loader import LoadError
from load_shedding import may_recover, should_shed
from run_control import RealClock
from stream_buffer import PERIODIC_LANE, RECOVERED_LANE


class MeshJoinThread(threading.Thread):
    def __init__(self, control, buffer, join, loader, shed_store, clock=None, idle_wait=0.05,
                 load_attempts=3, retry_wait=1.0):
        super().__init__(name="MeshJoinThread", daemon=True)
        self.control, self.buffer, self.mesh = control, buffer, join  # not 'self.join': that is Thread.join()
        self.loader, self.shed_store = loader, shed_store
        self.clock = clock or RealClock()
        self.idle_wait, self.load_attempts, self.retry_wait = idle_wait, load_attempts, retry_wait
        self._slot = threading.Condition()
        self._pending = None                  # deque: the submitted periodic group still being admitted
        self._draining = threading.Event()
        self._recovering = set()              # source ids of recovered records not yet loaded
        self._last_shed_id = 0                # recovery cursor (oldest first, never fetched twice)
        self._snapshot_lock = threading.Lock()
        self._snapshot = {}
        self.error = None
        self.done = threading.Event()
        self.stats = {"periodic_admitted": 0, "shed_peak": 0, "recovered_admitted": 0, "recovered_loaded": 0,
                      "facts_loaded": 0, "already_loaded": 0, "unmatched": 0, "load_retries": 0}
        self.shed_pending = shed_store.pending_count()
        self._publish()

    # ------------------------------------------------------------ called by PeriodicThread / startup
    def submit_periodic(self, records):
        """Hand over one extracted periodic group. Waits only while the previous group is still being admitted."""
        records = list(records)
        if not records:
            return
        with self._slot:
            while self._pending is not None and not self.done.is_set():
                self._slot.wait(0.2)
            if self.done.is_set():
                raise RuntimeError("MeshJoinThread has stopped; the group stays released and is offered again at restart")
            self._pending = deque(records)
            self._slot.notify_all()

    def periodic_waiting(self):
        with self._slot:
            return self._pending is not None

    def request_drain(self):
        self._draining.set()

    # ------------------------------------------------------------ one iteration
    def _admit_periodic(self):
        with self._slot:
            pending = self._pending
        if not pending:
            return False
        moved = 0
        while pending and self.buffer.put(pending[0], PERIODIC_LANE):
            pending.popleft()
            moved += 1
        self.stats["periodic_admitted"] += moved
        shed = 0
        mode = self.control.speed_mode
        if pending and should_shed(mode, self.buffer.free_space() == 0, self._draining.is_set()):
            batch = list(pending)
            self.shed_store.shed(batch, mode)        # persisted and committed first ...
            pending.clear()                          # ... only then dropped from memory
            shed = len(batch)
            self.stats["shed_peak"] += shed
            self.shed_pending += shed
        if not pending:
            with self._slot:
                self._pending = None
                self._slot.notify_all()
        return bool(moved or shed)

    def _load(self, records):
        for attempt in range(1, self.load_attempts + 1):
            try:
                result = self.loader.load(records)
                break
            except LoadError:
                if attempt == self.load_attempts:
                    raise
                self.stats["load_retries"] += 1
                self.clock.sleep(self.retry_wait)
        self.stats["facts_loaded"] += result["facts_inserted"]
        self.stats["already_loaded"] += result["already_loaded"]
        done_recovered = [r.source_record_id for r in records if r.source_record_id in self._recovering]
        if done_recovered:
            self.shed_store.mark_recovered(done_recovered)   # facts committed -> now safely recovered
            self._recovering.difference_update(done_recovered)
            self.stats["recovered_loaded"] += len(done_recovered)
            self.shed_pending -= len(done_recovered)

    def _recover(self):
        if not may_recover(self.control.recovery_allowed(), self.periodic_waiting(), self._draining.is_set()):
            return False
        free = self.buffer.free_space()
        if free <= 0:
            return False
        moved = 0
        for shed_id, record in self.shed_store.fetch_unrecovered(self._last_shed_id, min(free, self.mesh.chunk_size)):
            if record.source_record_id in self._recovering:
                self._last_shed_id = shed_id
                continue
            if not self.buffer.put(record, RECOVERED_LANE):
                break                                       # no room after all: fetched again next time
            self._recovering.add(record.source_record_id)
            self._last_shed_id = shed_id
            moved += 1
        self.stats["recovered_admitted"] += moved
        return moved > 0

    def iteration(self):
        """One loop pass. Returns True if anything happened."""
        busy = self._admit_periodic()
        busy = (self.mesh.step() is not None) or busy
        completed = self.mesh.take_completed()
        if completed:
            self._load(completed)
        if self.mesh.unmatched:
            unmatched = list(self.mesh.unmatched)
            self.loader.log_unmatched(unmatched)
            self.mesh.unmatched.clear()
            self.stats["unmatched"] += len(unmatched)
        busy = self._recover() or busy
        self._publish()
        return busy

    def drained(self):
        return not self.periodic_waiting() and len(self.buffer) == 0 and not self.mesh.queue

    def run(self):
        try:
            while True:
                if self._draining.is_set() and self.drained():
                    break
                if not self.iteration() and not self._draining.is_set():
                    self.buffer.wait_for_records(timeout=self.idle_wait)
        except Exception as e:  # noqa: BLE001 - nothing is lost: see decision D6 restart checks
            self.error = f"MeshJoinThread: {e}"
            self.control.request_stop()
        finally:
            self._publish()
            self.done.set()
            with self._slot:
                self._slot.notify_all()

    # ------------------------------------------------------------ status
    def _publish(self):
        c = self.mesh.counts()
        snap = dict(self.stats, records_in_h=c["records_in_h"], rounds=c["round"], shed_pending=self.shed_pending,
                    entered_h=c["entered_h"], recovering=len(self._recovering), error=self.error)
        with self._snapshot_lock:
            self._snapshot = snap

    def snapshot(self):
        with self._snapshot_lock:
            return dict(self._snapshot)
