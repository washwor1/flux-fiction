"""Opt-in engine event-loop lag probe (diagnostic; FF_LAG_PROFILE=1).

The engine is one Python thread driving one Flux reactor. Any callback that
runs long delays every message queued behind it, including sim-exec start
requests, so jobs are stamped STARTED late. This probe tells engine-side lag
apart from Flux-side lag:

* heartbeat: a 10 ms reactor timer. A gap between ticks larger than the
  period is time the reactor thread spent inside some other callback.
* sampler: a daemon thread that, while the heartbeat is overdue, captures
  the main thread's Python stack, so a stall can be attributed to code.
* starts: real (monotonic) and faked time at which each start_job begins.

Monotonic time is never faked (FAKETIME_DONT_FAKE_MONOTONIC=1); time.time()
is the faked clock, recorded alongside so the two can be related.
"""
from __future__ import annotations

import json
import logging
import os
import sys
import threading
import time
import traceback

logger = logging.getLogger(__name__)

ENV = "FF_LAG_PROFILE"


def enabled() -> bool:
    return os.environ.get(ENV, "") not in ("", "0")


class LagProbe:
    def __init__(self, adapter, path, tick_s=0.01, gap_record_s=0.02,
                 stall_sample_s=0.05, sample_every_s=0.01, stack_depth=14):
        self.adapter = adapter
        self.path = path
        self.tick_s = tick_s
        self.gap_record_s = gap_record_s
        self.stall_sample_s = stall_sample_s
        self.sample_every_s = sample_every_s
        self.stack_depth = stack_depth
        self.gaps = []        # [mono_prev, mono_now, fake_now]
        self.clock_map = []   # [mono, fake] about once a second
        self.starts = []      # [jobid, mono, fake]
        self.samples = []     # [mono, overdue_s, [frames...]]
        self._last = None
        self._last_map = 0.0
        self._timer = None
        self._thread = None
        self._stop = threading.Event()
        self._main_ident = threading.main_thread().ident

    def start(self):
        self._last = time.monotonic()
        self._timer = self.adapter.start_timer(self.tick_s, self._tick)
        self._thread = threading.Thread(target=self._sample_loop, name="ff-lagprobe", daemon=True)
        self._thread.start()
        logger.info("lag probe on: tick %.3fs, stall sampling above %.3fs -> %s",
                    self.tick_s, self.stall_sample_s, self.path)

    def _tick(self):
        now = time.monotonic()
        if now - self._last > self.gap_record_s:
            self.gaps.append([self._last, now, time.time()])
        if now - self._last_map >= 1.0:
            self.clock_map.append([now, time.time()])
            self._last_map = now
        self._last = now

    def record_start(self, jobid):
        self.starts.append([str(jobid), time.monotonic(), time.time()])

    def _sample_loop(self):
        # time.sleep, not Event.wait: E0's libfaketime 2b95f2f mis-converts
        # sem_timedwait deadlines under the shared clock (fixed in dce7970).
        while not self._stop.is_set():
            time.sleep(self.sample_every_s)
            last = self._last
            if last is None:
                continue
            overdue = time.monotonic() - last
            if overdue < self.stall_sample_s:
                continue
            frame = sys._current_frames().get(self._main_ident)
            if frame is None:
                continue
            stack = traceback.extract_stack(frame)[-self.stack_depth:]
            self.samples.append([
                time.monotonic(), overdue,
                ["{}:{}:{}".format(os.path.basename(f.filename), f.name, f.lineno) for f in stack],
            ])

    def stop_and_dump(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)
        if self._timer is not None:
            try:
                self.adapter.stop_timer(self._timer)
            except Exception:
                pass
            self._timer = None
        try:
            with open(self.path, "w", encoding="utf-8") as f:
                json.dump({
                    "tick_s": self.tick_s,
                    "gap_record_s": self.gap_record_s,
                    "stall_sample_s": self.stall_sample_s,
                    "gaps": self.gaps,
                    "clock_map": self.clock_map,
                    "starts": self.starts,
                    "samples": self.samples,
                }, f)
            logger.info("lag probe: %d gaps, %d stall samples, %d starts -> %s",
                        len(self.gaps), len(self.samples), len(self.starts), self.path)
        except Exception:
            logger.exception("lag probe dump failed")
