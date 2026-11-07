"""
stream_buffer.py
The MESHJOIN stream buffer (assignment Section 4.1): a waiting area for transactions that have
arrived but are not yet in the hash table H. Capacity: 1,000 transactions (Section 12).

One buffer with three lanes that share the same capacity:
    online     - records from the online stream (OnlineThread)
    periodic   - records from released periodic groups (PeriodicThread)
    recovered  - periodic records read back from the shed table (load-shedding module, Phase 7)
MESHJOIN takes records in priority order: online first, then periodic, then recovered
(Section 12, "Priority of execution").

Thread safe: producers and the MESHJOIN thread share one lock/condition.
Load shedding is NOT decided here; this class only reports free space (Phase 7 uses it).
"""

import threading
from collections import deque

import config as cfg

ONLINE_LANE = "online"
PERIODIC_LANE = "periodic"
RECOVERED_LANE = "recovered"
LANES = (ONLINE_LANE, PERIODIC_LANE, RECOVERED_LANE)  # priority order
LANE_SALES_MODE = {ONLINE_LANE: cfg.ONLINE, PERIODIC_LANE: cfg.PERIODIC, RECOVERED_LANE: cfg.PERIODIC}


class StreamBuffer:
    def __init__(self, capacity=cfg.STREAM_BUFFER_LIMIT):
        if capacity < 1:
            raise ValueError("capacity must be at least 1")
        self.capacity = capacity
        self._lanes = {lane: deque() for lane in LANES}
        self._cond = threading.Condition()
        self.received_total = 0   # records ever added to the buffer
        self.taken_total = 0      # records ever removed by take() (i.e. moved into MESHJOIN's H)

    # ------------------------------------------------------------ helpers (call with lock held)
    def _size(self):
        return sum(len(q) for q in self._lanes.values())

    @staticmethod
    def _check(record, lane):
        if lane not in LANE_SALES_MODE:
            raise ValueError(f"unknown lane {lane!r}")
        if record.sales_mode != LANE_SALES_MODE[lane]:
            raise ValueError(f"{record.source_record_id}: sales_mode {record.sales_mode!r} "
                             f"does not belong in the {lane} lane")

    # ------------------------------------------------------------ producers
    def put(self, record, lane):
        """Add one record if there is room. Returns False (record NOT added) when the buffer is full."""
        self._check(record, lane)
        with self._cond:
            if self._size() >= self.capacity:
                return False
            self._lanes[lane].append(record)
            self.received_total += 1
            self._cond.notify_all()
            return True

    def put_wait(self, record, lane, timeout=None):
        """Wait until there is room, then add. Returns False only if the timeout expired (record NOT added)."""
        self._check(record, lane)
        with self._cond:
            if not self._cond.wait_for(lambda: self._size() < self.capacity, timeout=timeout):
                return False
            self._lanes[lane].append(record)
            self.received_total += 1
            self._cond.notify_all()
            return True

    # ------------------------------------------------------------ consumer (MESHJOIN thread)
    def take(self, max_records):
        """Remove and return up to max_records records: online first, then periodic, then recovered."""
        taken = []
        with self._cond:
            for lane in LANES:
                q = self._lanes[lane]
                while q and len(taken) < max_records:
                    taken.append(q.popleft())
            if taken:
                self.taken_total += len(taken)
                self._cond.notify_all()  # wake producers waiting for space
        return taken

    def wait_for_records(self, timeout=None):
        """Block until at least one record is waiting (or timeout). Returns True if records are waiting."""
        with self._cond:
            return self._cond.wait_for(lambda: self._size() > 0, timeout=timeout)

    # ------------------------------------------------------------ status
    def __len__(self):
        with self._cond:
            return self._size()

    def free_space(self):
        with self._cond:
            return self.capacity - self._size()

    def counts(self):
        with self._cond:
            result = {lane: len(q) for lane, q in self._lanes.items()}
            result["total"] = sum(result.values())
            result["capacity"] = self.capacity
            result["received_total"] = self.received_total
            result["taken_total"] = self.taken_total
            return result
