"""
online_thread.py
OnlineThread (assignment Sections 4.4 and 5.2): reads online_sales_stream.csv LINE BY LINE and puts
each transaction into the online lane of the MESHJOIN stream buffer at the current arrival speed
(80 t/s peak, 10 t/s non-peak by default; re-read for every record, so a change applies at once).

  * source_record_id = 'ON-<line>', where line 1 is the first data row after the header - the same
    numbering used by meshjoin.online_record and the integration tests (stable across runs).
  * Online transactions are never shed: when the buffer is full this thread waits for space.
  * In 'periodic' form mode the reader is paused and keeps its place in the file.
  * Restart (decision D6): lines whose ON- id is already in Fact_Sales are skipped without pacing.
"""

import csv
import threading

import config as cfg
from meshjoin import online_record
from run_control import RealClock
from stream_buffer import ONLINE_LANE

PUT_WAIT_SECONDS = 0.2


class OnlineThread(threading.Thread):
    def __init__(self, control, buffer, csv_path, already_loaded=None, clock=None):
        super().__init__(name="OnlineThread", daemon=True)
        self.control, self.buffer, self.csv_path = control, buffer, csv_path
        self.already_loaded = already_loaded or set()
        self.clock = clock or RealClock()
        self.sent = 0                  # records put into the stream buffer
        self.skipped_loaded = 0        # restart: lines already in Fact_Sales
        self.last_line = 0
        self.end_of_file = False
        self.error = None
        self.done = threading.Event()
        self._next_due = None
        self._interval = None

    def _stopping(self):
        return self.control.stop_producers.is_set()

    def _sleep_until(self, when):
        while not self._stopping():
            remaining = when - self.clock.now()
            if remaining <= 0:
                return True
            self.clock.sleep(min(remaining, 0.1))
        return False

    def _pace(self):
        """Wait so that records leave at the current speed (transactions per second)."""
        interval = 1.0 / self.control.current_speed()
        now = self.clock.now()
        if self._next_due is None or interval != self._interval or self._next_due < now - 1.0:
            self._next_due, self._interval = now, interval    # (re)start the schedule; no catch-up burst
        if not self._sleep_until(self._next_due):
            return False
        self._next_due += interval
        return True

    def _wait_while_paused(self):
        while not self._stopping() and not self.control.online_allowed():
            self.control.wait_for_change(0.2)
            self._next_due = None
        return not self._stopping()

    def run(self):
        try:
            with open(self.csv_path, newline="", encoding="utf-8") as f:
                reader = csv.reader(f)
                header = next(reader, None)
                if header != cfg.ONLINE_FILE_COLUMNS:
                    raise ValueError(f"unexpected header in {self.csv_path}: {header}")
                for line_no, values in enumerate(reader, start=1):
                    if self._stopping():
                        return
                    if f"ON-{line_no}" in self.already_loaded:
                        self.skipped_loaded += 1
                        self.last_line = line_no
                        continue
                    if not self._wait_while_paused() or not self._pace():
                        return
                    record = online_record(line_no, dict(zip(header, values)))
                    while not self.buffer.put_wait(record, ONLINE_LANE, timeout=PUT_WAIT_SECONDS):
                        if self._stopping():
                            return            # not accepted: it will be read again on the next run
                    self.sent += 1
                    self.last_line = line_no
            self.end_of_file = True
        except Exception as e:  # noqa: BLE001 - reported in status; the program stops safely
            self.error = f"OnlineThread: {e}"
            self.control.request_stop()
        finally:
            self.done.set()
