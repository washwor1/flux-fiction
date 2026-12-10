"""start_time_source = "lag_agnostic": STARTED as an infinitely fast scheduler would stamp it."""
from __future__ import annotations

import importlib.util
import sys
import types

import pytest

try:
    _tqdm_missing = importlib.util.find_spec("tqdm") is None
except ValueError:
    _tqdm_missing = "tqdm" not in sys.modules
if _tqdm_missing:
    tqdm_stub = types.ModuleType("tqdm")
    tqdm_stub.tqdm = lambda *args, **kwargs: None
    sys.modules["tqdm"] = tqdm_stub

from flux_fiction._core.engine import Simulation, _queue_policy
from flux_fiction._core.events import EventList


class _Adapter:
    def __init__(self, nodes=None):
        self.nodes = nodes or {}
        self.lookups = 0

    def get_kvs_stats(self):
        return {"dbfile_size": 0, "object_count": 0}

    def nodelist_lookup(self, jobid):
        self.lookups += 1
        n = self.nodes.get(jobid, [])
        return n, "flux_nodelist" if n else "missing"


def _sim(adapter=None, **kw):
    kw.setdefault("start_time_source", "lag_agnostic")
    return Simulation(adapter or _Adapter(), EventList(), {}, **kw)


def _job(jobid, submit, nodes=None):
    j = types.SimpleNamespace(jobid=jobid, submit_time=submit)
    if nodes is not None:
        j.allocated_nodes = list(nodes)
    return j


def test_start_is_latest_release_of_own_nodes_not_latest_finish():
    sim = _sim()
    sim._record_release(_job(1, 0.0, [0, 1]), 100.0)   # frees 0,1 at 100
    sim._record_release(_job(2, 0.0, [2]), 140.0)      # frees 2 at 140 (unrelated)
    sim.current_time = 150.0                           # Flux allocated during a slow loop
    assert sim._lag_agnostic_start(_job(3, 10.0, [0, 1])) == 100.0


def test_never_before_submit():
    sim = _sim()
    sim._record_release(_job(1, 0.0, [0]), 100.0)
    sim.current_time = 130.0
    assert sim._lag_agnostic_start(_job(2, 120.0, [0])) == 120.0


def test_fresh_nodes_start_at_submit():
    sim = _sim()
    sim.current_time = 50.0
    assert sim._lag_agnostic_start(_job(1, 42.0, [7])) == 42.0


def test_latest_finish_rule_uses_any_completion():
    sim = _sim(lag_agnostic_rule="latest_finish")
    sim._record_release(_job(1, 0.0, [0]), 100.0)
    sim._record_release(_job(2, 0.0, [5]), 140.0)
    sim.current_time = 150.0
    assert sim._lag_agnostic_start(_job(3, 10.0, [0])) == 140.0


def test_nodes_rule_falls_back_to_latest_finish_without_nodelist():
    sim = _sim()
    sim._record_release(_job(1, 0.0, [0]), 100.0)
    sim.current_time = 150.0
    assert sim._lag_agnostic_start(_job(9, 10.0)) == 100.0
    assert sim.lag_agnostic_node_fallbacks == 1


def test_nodes_looked_up_when_not_cached():
    ad = _Adapter({3: [0]})
    sim = _sim(ad)
    sim._record_release(_job(1, 0.0, [0]), 100.0)
    sim._record_release(_job(2, 0.0, [1]), 120.0)
    sim.current_time = 130.0
    j = _job(3, 10.0)
    assert sim._lag_agnostic_start(j) == 100.0
    assert j.allocated_nodes == [0] and ad.lookups == 1


def test_fcfs_never_starts_before_the_job_ahead():
    sim = _sim(lag_agnostic_fcfs=True)
    sim._record_release(_job(1, 0.0, [0]), 100.0)
    sim._record_release(_job(2, 0.0, [1]), 140.0)
    sim.current_time = 150.0
    assert sim._lag_agnostic_start(_job(3, 10.0, [1])) == 140.0   # head of queue
    assert sim._lag_agnostic_start(_job(4, 11.0, [0])) == 140.0   # nodes free at 100, but behind job 3


def test_backfill_policies_have_no_order_floor():
    sim = _sim()
    sim._record_release(_job(1, 0.0, [0]), 100.0)
    sim._record_release(_job(2, 0.0, [1]), 140.0)
    sim.current_time = 150.0
    assert sim._lag_agnostic_start(_job(3, 10.0, [1])) == 140.0
    assert sim._lag_agnostic_start(_job(4, 11.0, [0])) == 100.0


def test_never_after_current_time():
    sim = _sim()
    sim._record_release(_job(1, 0.0, [0]), 100.0)
    sim.current_time = 100.0
    assert sim._lag_agnostic_start(_job(2, 10.0, [0])) == 100.0


def test_release_keeps_latest_per_node():
    sim = _sim()
    sim._record_release(_job(1, 0.0, [0]), 100.0)
    sim._record_release(_job(2, 0.0, [0]), 90.0)
    assert sim._node_release[0] == 100.0 and sim._last_finish_time == 100.0


def test_bad_rule_rejected():
    with pytest.raises(ValueError):
        _sim(lag_agnostic_rule="nope")


def test_queue_policy_from_config_json(tmp_path):
    p = tmp_path / "s.json"
    p.write_text('{"sched-fluxion-qmanager": {"queue-policy": "fcfs"}}')
    assert _queue_policy(str(p)) == "fcfs"
    assert _queue_policy(None) is None
    assert _queue_policy(str(tmp_path / "missing.json")) is None


def test_completion_never_delivered_in_the_past():
    # START back-dated to 100 with runtime 30, but events up to 200 are
    # already delivered: the completion goes out now, not at 130.
    sim = _sim()
    sim.current_time = 200.0
    assert sim._lag_agnostic_delivery(130.0) == 200.0
    assert sim._lag_agnostic_delivery(250.0) == 250.0
    assert sim.lag_agnostic_late_completions == 1
    assert sim.lag_agnostic_max_late_s == pytest.approx(70.0)


class _DoneJob:
    def __init__(self, jobid, start, runtime, nodes):
        self.jobid = jobid
        self.start_time = start
        self.elapsed_time = runtime
        self.allocated_nodes = list(nodes)
        self.state_transitions = {}
        self.completed = False

    @property
    def complete_time(self):
        return self.start_time + self.elapsed_time

    def record_state_transition(self, state, t):
        self.state_transitions[state] = t

    def complete(self, adapter):
        self.completed = True


def test_late_delivery_keeps_logical_finish_and_release():
    sim = _sim()
    sim.current_time = 200.0
    job = _DoneJob(1, 100.0, 30.0, [3])
    sim.complete_job(job)
    assert job.completed
    assert job.state_transitions["COMPLETED"] == 130.0
    assert sim._node_release[3] == 130.0
    assert sim._last_finish_time == 130.0
