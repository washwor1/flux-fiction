"""Workload events that fall due while the quiescence gates are pending are delivered on time."""
from __future__ import annotations

import importlib.util
import json
import sys
import types
from pathlib import Path

try:
    _tqdm_missing = importlib.util.find_spec("tqdm") is None
except ValueError:
    _tqdm_missing = "tqdm" not in sys.modules
if _tqdm_missing:
    tqdm_stub = types.ModuleType("tqdm")
    tqdm_stub.tqdm = lambda *args, **kwargs: None
    sys.modules["tqdm"] = tqdm_stub

from flux_fiction._core.engine import Simulation
from flux_fiction._core.events import EventList


class _Clock:
    """Stand-in for FakeTimeController: emulated time = initial_epoch + sim time."""

    tolerance = 1e-6

    def __init__(self):
        self.now = 0.0
        self.advanced_to = []

    def target_time(self, t):
        return float(t)

    def current_effective_time(self):
        return self.now

    def advance_to(self, t):
        self.advanced_to.append(float(t))
        if t > self.now:
            self.now = float(t)


class _Adapter:
    def __init__(self, log):
        self.log = log
        self.simulation = None
        self.replies = []        # pending quiescence callbacks, oldest first
        self.timers = []         # [delay, callback, active]
        self.stop_called = False

    def open(self, simulation):
        self.simulation = simulation

    def get_kvs_stats(self):
        return {"dbfile_size": 0, "object_count": 0}

    def accumulate_quiescent(self, payload):
        self.log.append(("accumulate", json.loads(payload)["expect"]))

    def query_quiescent(self, payload, return_cb):
        self.log.append(("probe", json.loads(payload)["epoch"]))
        self.replies.append(return_cb)

    def reply(self):
        self.replies.pop(0)(None, None)

    def start_oneshot_timer(self, delay, cb):
        t = [delay, cb, True]
        self.timers.append(t)
        return t

    def stop_timer(self, t):
        t[2] = False

    def fire(self):
        live = [t for t in self.timers if t[2]]
        assert len(live) == 1, live
        live[0][2] = False
        live[0][1]()

    def live_timer(self):
        live = [t for t in self.timers if t[2]]
        return live[0] if live else None

    def stop_reactor(self):
        self.stop_called = True


def _sim(tmp_path, *, enabled=True):
    log = []
    ev = EventList()
    ev.add_event(0.0, lambda: log.append(("event", 0.0)))
    ev.add_event(5.0, lambda: log.append(("event", 5.0)))
    ev.add_event(10.0, lambda: log.append(("event", 10.0)))
    adapter = _Adapter(log)
    clock = _Clock()
    sim = Simulation(adapter=adapter, event_list=ev, job_map={}, output_dir=str(tmp_path) + "/",
                     faketime_controller=clock, dispatch_due_events=enabled)
    adapter.open(sim)
    sim.step_expect[0.0]["submits"] = 1
    sim.step_expect[5.0]["finishes"] = 1
    sim.step_expect[10.0]["finishes"] = 1
    return sim, adapter, clock, log


def test_event_due_during_wait_is_delivered_at_its_time(tmp_path: Path):
    sim, adapter, clock, log = _sim(tmp_path)
    sim.advance()                                   # bucket 0, probe in flight
    assert log[-1] == ("probe", 1)
    assert adapter.live_timer()[0] == 5.0           # armed for the next event

    clock.now = 5.0                                 # scheduler still busy at t=5
    adapter.fire()
    # expectations reach the jobtap before the bucket acts
    i_acc = log.index(("accumulate", {"submits": 0, "finishes": 1}))
    assert log.index(("event", 5.0)) > i_acc
    assert sim.current_time == 5.0 and sim.due_buckets_dispatched == 1
    assert 5.0 not in clock.advanced_to             # no clock jump while waiting
    assert adapter.live_timer()[0] == 5.0           # re-armed for t=10

    adapter.reply()                                 # reply to the t=0 probe: stale
    assert sim.stale_quiescence_replies == 1
    assert log[-1] == ("probe", 2)                  # re-probed at the new epoch
    adapter.reply()                                 # quiescent: advance to t=10
    assert ("event", 10.0) in log and 10.0 in clock.advanced_to
    assert adapter.stop_called is False             # still waiting on t=10's probe
    adapter.reply()
    assert adapter.stop_called is True
    assert [e for e in log if e[0] == "event"] == [("event", 0.0), ("event", 5.0), ("event", 10.0)]


def test_timer_firing_early_delivers_nothing_and_rearms(tmp_path: Path):
    sim, adapter, clock, log = _sim(tmp_path)
    sim.advance()
    clock.now = 4.0
    adapter.fire()
    assert ("event", 5.0) not in log and sim.due_buckets_dispatched == 0
    assert adapter.live_timer()[0] == 1.0


def test_reply_before_due_time_cancels_timer(tmp_path: Path):
    sim, adapter, clock, log = _sim(tmp_path)
    sim.advance()
    adapter.reply()                                 # quiescent quickly: jump to t=5
    assert 5.0 in clock.advanced_to and sim.due_buckets_dispatched == 0
    assert adapter.live_timer()[0] == 5.0           # the old timer was cancelled, new one for t=10
    assert sum(1 for t in adapter.timers if t[2]) == 1


def test_disabled_keeps_one_bucket_per_reply(tmp_path: Path):
    sim, adapter, clock, log = _sim(tmp_path, enabled=False)
    sim.advance()
    assert adapter.timers == []
    clock.now = 7.0
    assert ("event", 5.0) not in log
    adapter.reply()
    assert ("event", 5.0) in log and sim.due_buckets_dispatched == 0


def test_no_faketime_means_no_timer(tmp_path: Path):
    log = []
    ev = EventList()
    ev.add_event(0.0, lambda: None)
    ev.add_event(5.0, lambda: None)
    adapter = _Adapter(log)
    sim = Simulation(adapter=adapter, event_list=ev, job_map={}, output_dir=str(tmp_path) + "/")
    adapter.open(sim)
    sim.advance()
    assert adapter.timers == []
