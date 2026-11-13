"""
run_control.py
Shared run state for the three threads, the running-program commands (assignment Section 6.1),
and the speed / hour-scale options (Sections 5.2, 5.3 and 12).

Form mode  (which transactional forms flow):  online | periodic | both
Speed mode (stream arrival rate):            peak (80 t/s, shedding allowed) |
                                              non-peak (10 t/s, recovery of shed rows allowed)

Commands: online, periodic, both, peak, non-peak, status, quit   (the seven required commands)
          speed <peak|non-peak> <transactions per second>         (extra: Section 12 says both
                                                                   speeds can be changed while running)
"""

import argparse
import threading
import time

import config as cfg

FORMS = ("online", "periodic", "both")
SPEED_MODES = ("peak", "non-peak")
MAX_SPEED = 100000


class RealClock:
    """Real time. Tests use a fake clock with the same two methods."""

    @staticmethod
    def now():
        return time.monotonic()

    @staticmethod
    def sleep(seconds):
        if seconds > 0:
            time.sleep(seconds)


def parse_run_options(argv=None):
    """--peak / --non-peak speeds and --hour-seconds (Section 5.2: speed set from the command line)."""
    p = argparse.ArgumentParser(description="Near-real-time and periodic retail DW with MESHJOIN")
    p.add_argument("--peak", type=float, default=cfg.PEAK_SPEED, help="peak speed, transactions/second (default 80)")
    p.add_argument("--non-peak", dest="non_peak", type=float, default=cfg.NON_PEAK_SPEED,
                   help="non-peak speed, transactions/second (default 10)")
    p.add_argument("--hour-seconds", dest="hour_seconds", type=float, default=cfg.SIMULATED_HOUR_SECONDS,
                   help="real seconds in one simulated hour (default 60)")
    p.add_argument("--mode", choices=SPEED_MODES, default="peak", help="arrival mode at start (default peak)")
    p.add_argument("--live-cache", dest="live_cache", action="store_true",
                   help="Section 16 bonus: Live results wait in Live_Cache and are copied into Fact_Sales "
                        "during non-peak mode (default: off, Live results go straight into Fact_Sales)")
    p.add_argument("--status-file", dest="status_file", default=None, metavar="PATH",
                   help="optional monitoring: write the pipeline status as JSON to PATH every 2 seconds "
                        "(for the read-only dashboard). Default: off; processing is not affected")
    args = p.parse_args(argv)
    for name in ("peak", "non_peak", "hour_seconds"):
        value = getattr(args, name)
        if not 0 < value <= MAX_SPEED:
            p.error(f"--{name.replace('_', '-')} must be a positive number")
    return args


class RunControl:
    def __init__(self, peak_speed=cfg.PEAK_SPEED, non_peak_speed=cfg.NON_PEAK_SPEED,
                 hour_seconds=cfg.SIMULATED_HOUR_SECONDS, form="both", speed_mode="peak"):
        if form not in FORMS or speed_mode not in SPEED_MODES:
            raise ValueError("invalid start mode")
        self._lock = threading.Condition()
        self._form = form
        self._speed_mode = speed_mode
        self._speeds = {"peak": float(peak_speed), "non-peak": float(non_peak_speed)}
        self.hour_seconds = float(hour_seconds)
        self.stop_producers = threading.Event()   # set by quit (or a fatal error): producers stop
        self.status_provider = None               # callable returning a status snapshot dict

    # ------------------------------------------------------------ state (thread safe)
    @property
    def form(self):
        with self._lock:
            return self._form

    @property
    def speed_mode(self):
        with self._lock:
            return self._speed_mode

    def speeds(self):
        with self._lock:
            return dict(self._speeds)

    def current_speed(self):
        with self._lock:
            return self._speeds[self._speed_mode]

    def online_allowed(self):
        return self.form in ("online", "both")

    def periodic_allowed(self):
        return self.form in ("periodic", "both")

    def shedding_allowed(self):
        return self.speed_mode == "peak"

    def recovery_allowed(self):
        """Shed rows are processed only in non-peak mode, and not in online-only mode (decision D7)."""
        return self.speed_mode == "non-peak" and self.periodic_allowed()

    def wait_for_change(self, timeout):
        with self._lock:
            self._lock.wait(timeout)

    def request_stop(self):
        self.stop_producers.set()
        with self._lock:
            self._lock.notify_all()

    def _set(self, **changes):
        with self._lock:
            for k, v in changes.items():
                setattr(self, "_" + k, v)
            self._lock.notify_all()

    # ------------------------------------------------------------ text
    def startup_text(self, buffer_limit=cfg.STREAM_BUFFER_LIMIT):
        s = self.speeds()
        return "\n".join([
            f"Stream arrival mode : {self.speed_mode}",
            f"Peak speed          : {s['peak']:g} transactions/second",
            f"Non-peak speed      : {s['non-peak']:g} transactions/second",
            f"One simulated hour  : {self.hour_seconds:g} seconds",
            f"Stream buffer limit : {buffer_limit:,} transactions",
            f"Form mode           : {self.form}",
        ])

    def status_text(self):
        snap = self.status_provider() if self.status_provider else {}
        buf = snap.get("buffer", {})
        lines = [
            f"mode            : form={self.form}, arrival={self.speed_mode}",
            f"speed           : {self.current_speed():g} transactions/second "
            f"(peak {self.speeds()['peak']:g}, non-peak {self.speeds()['non-peak']:g})",
            f"stream buffer   : {buf.get('total', 0):,} / {buf.get('capacity', cfg.STREAM_BUFFER_LIMIT):,} "
            f"(online {buf.get('online', 0):,}, periodic {buf.get('periodic', 0):,}, recovered {buf.get('recovered', 0):,})",
            f"transactions in H: {snap.get('records_in_h', 0):,}",
            f"still on shed disk: {snap.get('shed_pending', 0):,} (shed rows waiting for recovery)",
        ]
        if snap.get("facts_in_dw") is not None:
            lines.append(f"facts in Fact_Sales: {snap['facts_in_dw']:,}")
        if snap.get("live_cache"):
            lines.append(f"Live rows waiting in Live_Cache: {snap.get('cache_pending', 0):,} "
                         f"(copied to Fact_Sales in non-peak mode)")
        if snap.get("periodic_waiting_on_disk") is not None:
            lines.append(f"periodic rows not yet released (waiting on disk): {snap['periodic_waiting_on_disk']:,}")
        if snap:
            lines.append(f"progress        : online sent {snap.get('online_sent', 0):,} | periodic groups released "
                         f"{snap.get('groups_released', 0)}/48 | facts loaded {snap.get('facts_loaded', 0):,} | "
                         f"shed in peak {snap.get('shed_peak', 0):,} | recovered {snap.get('recovered', 0):,} | "
                         f"unmatched {snap.get('unmatched', 0):,}")
            if snap.get("error"):
                lines.append(f"ERROR           : {snap['error']}")
        return "\n".join(lines)

    # ------------------------------------------------------------ commands
    def handle_command(self, text):
        """Returns (message, quit_requested). Unknown input changes nothing."""
        words = text.strip().lower().split()
        if not words:
            return "", False
        cmd = words[0]
        if cmd in FORMS and len(words) == 1:
            self._set(form=cmd)
            meaning = {"online": "online form only; periodic groups are not extracted",
                       "periodic": "periodic groups only; the online stream reader is paused",
                       "both": "both forms; online transactions are taken first"}[cmd]
            return f"form mode = {cmd} ({meaning})", False
        if cmd in SPEED_MODES and len(words) == 1:
            self._set(speed_mode=cmd)
            meaning = ("fast speed; shedding periodic transactions to disk is allowed" if cmd == "peak"
                       else "slow speed; processing shed transactions is allowed")
            return f"arrival mode = {cmd} ({self.current_speed():g} t/s; {meaning})", False
        if cmd == "speed" and len(words) == 3 and words[1] in SPEED_MODES:
            try:
                value = float(words[2])
            except ValueError:
                value = -1
            if not 0 < value <= MAX_SPEED:
                return "speed must be a positive number of transactions per second", False
            with self._lock:
                self._speeds[words[1]] = value
                self._lock.notify_all()
            return f"{words[1]} speed = {value:g} transactions/second", False
        if cmd == "status" and len(words) == 1:
            return self.status_text(), False
        if cmd == "quit" and len(words) == 1:
            return "stopping: producers stop, accepted transactions are drained and loaded ...", True
        return ("commands: online | periodic | both | peak | non-peak | status | quit | "
                "speed <peak|non-peak> <transactions per second>"), False
