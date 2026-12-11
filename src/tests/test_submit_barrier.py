"""Non-blocking submit barrier (quiescence clock + adapter continuations).

The blocking barrier collected every job id with submit_get_id() before each
quiescence probe, so the reactor could not serve exec start requests while a
submission was in flight. With continuations the same invariant holds -- no
probe while any submission lacks its id -- but the reactor stays free.
"""

from __future__ import annotations

from collections import deque
from types import SimpleNamespace

from flux_fiction._adapters.mock.adapter import MockAdapter
from flux_fiction._core import events, models
from flux_fiction._core.engine import Simulation


def _job(nnodes: int = 1, submit_time: float = 0.0) -> models.Job:
    return models.Job(
        nnodes=nnodes,
        ncpus=nnodes * 4,
        submit_time=submit_time,
        elapsed_time=60.0,
        timelimit=120.0,
    )


class _ThenAdapter(MockAdapter):
    """Mock whose submit responses arrive later, via continuations."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.calls: list[str] = []
        self.held: deque = deque()
        self.start_nodes: dict[int, list[int]] = {}

    def supports_submit_then(self) -> bool:
        return True

    def submit_then(self, handle, callback) -> None:
        self.held.append(callback)

    def respond(self, n: int | None = None) -> None:
        """Deliver the next n submit responses (all if None)."""
        n = len(self.held) if n is None else n
        for _ in range(n):
            self.held.popleft()()

    def submit_get_id(self, handle) -> int:
        self.calls.append("submit_resolve")
        return super().submit_get_id(handle)

    def accumulate_quiescent(self, payload):
        self.calls.append("accumulate")
        return super().accumulate_quiescent(payload)

    def query_quiescent(self, payload, return_cb):
        self.calls.append("quiescent")
        return super().query_quiescent(payload, return_cb)

    def start_request_nodes(self, jobid):
        return self.start_nodes.get(jobid)

    def nodelist_lookup(self, jobid):
        self.calls.append("nodelist_lookup")
        return super().nodelist_lookup(jobid)


def _simulation(adapter, **kw) -> Simulation:
    sim = Simulation(adapter, events.EventList(), {}, async_submit=True, output_dir=None, **kw)
    adapter.open(sim)
    adapter.install_resources(SimpleNamespace(nnodes=8, ncpus=32, ngpus=0))
    return sim


def test_nonblocking_barrier_is_selected_only_with_continuations():
    assert _simulation(_ThenAdapter())._submit_barrier_nonblocking() is True
    # The plain mock has no continuations: keep the blocking drain.
    assert _simulation(MockAdapter())._submit_barrier_nonblocking() is False


def test_probe_is_held_until_every_submission_has_its_id():
    adapter = _ThenAdapter()
    sim = _simulation(adapter)
    jobs = [_job(submit_time=float(i)) for i in range(3)]
    for job in jobs:
        sim.submit_job(job)
    assert sim._unresolved_submits == 3
    assert sim._pending_submits == []

    assert sim._send_quiescence_probe() is True
    # Held, not sent, and nothing blocked waiting for an id.
    assert "quiescent" not in adapter.calls
    assert "submit_resolve" not in adapter.calls
    assert sim.quiescence_inflight is False
    assert sim.submit_barrier_waits == 1

    adapter.respond(2)
    assert "quiescent" not in adapter.calls
    adapter.respond(1)
    # The last response releases the probe, after every id was collected.
    assert sim._unresolved_submits == 0
    assert sim._probe_waiting is None
    assert sorted(sim.job_map) == sorted(j.jobid for j in jobs)
    last_resolve = max(i for i, c in enumerate(adapter.calls) if c == "submit_resolve")
    first_sched = min(i for i, c in enumerate(adapter.calls) if c in {"accumulate", "quiescent"})
    assert first_sched > last_resolve
    assert sim.quiescence_inflight is True


def test_repeated_probe_requests_while_held_send_one_probe_and_keep_final():
    adapter = _ThenAdapter()
    sim = _simulation(adapter)
    sim.submit_job(_job())
    sim._send_quiescence_probe(final=True)
    sim._send_quiescence_probe()
    assert sim.submit_barrier_waits == 1
    adapter.respond()
    assert adapter.calls.count("quiescent") == 1
    assert adapter.quiescent_payloads[-1]["final"] is True


def test_start_request_before_submit_response_is_deferred_then_started():
    adapter = _ThenAdapter()
    sim = _simulation(adapter)
    a, b = _job(), _job(submit_time=1.0)
    sim.submit_job(a)
    sim.submit_job(b)
    # The mock assigned ids at submit time; the engine does not know them yet.
    early = adapter.submitted[0]
    started = []
    real_start = Simulation.start_job

    def spy(self, jobid):
        if jobid in self.job_map:
            started.append(jobid)
        return real_start(self, jobid)

    sim.start_job = spy.__get__(sim)
    sim.start_job(early)
    assert early in sim._deferred_starts
    assert sim.deferred_start_requests == 1
    assert started == []

    adapter.respond()
    assert sim._deferred_starts == set()
    assert started == [early]


def test_job_nodes_come_from_the_start_request_without_an_rpc():
    adapter = _ThenAdapter()
    sim = _simulation(adapter)
    job = _job(nnodes=2)
    sim.submit_job(job)
    adapter.respond()
    adapter.start_nodes[job.jobid] = [4, 5]
    assert sim._job_nodes(job) == [4, 5]
    # Cached on the job: a later call needs no adapter at all.
    adapter.start_nodes.clear()
    assert sim._job_nodes(job) == [4, 5]
    assert "nodelist_lookup" not in adapter.calls


def test_job_nodes_empty_when_the_start_request_has_no_R():
    adapter = _ThenAdapter()
    sim = _simulation(adapter)
    job = _job()
    sim.submit_job(job)
    adapter.respond()
    assert sim._job_nodes(job) == []


def test_flux_nodes_from_R_reads_rv1_nodelist():
    from flux_fiction._adapters.flux import stats

    r = {"version": 1, "execution": {"R_lite": [], "nodelist": ["node[4-5]", "node7"]}}
    assert stats.nodes_from_R(r) == [4, 5, 7]


class _FakeDft:
    def __init__(self):
        self.events = []

    def get_instance(self):
        return self

    def log_event(self, name, cat, start_time, duration, int_args, string_args):
        self.events.append((name, start_time, duration, string_args["mhost"][1]))


class _AsyncNodes(_ThenAdapter):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.lookups: deque = deque()

    def supports_async_nodelist(self) -> bool:
        return True

    def nodelist_lookup_async(self, jobid, callback) -> None:
        self.lookups.append((jobid, callback))

    def answer(self, nodes_by_job):
        while self.lookups:
            jobid, cb = self.lookups.popleft()
            cb(nodes_by_job.get(jobid, []))


def _dft_job(sim, adapter):
    job = _job(nnodes=2)
    sim.submit_job(job)
    adapter.respond()
    job.mark_started(models.qtime(5.0))
    job.gap = 0.0
    return job


def test_dftracer_nodes_are_read_without_blocking(monkeypatch):
    from flux_fiction._core import engine

    dft = _FakeDft()
    monkeypatch.setattr(engine, "_dft_available", True)
    monkeypatch.setattr(engine, "dftracer", dft, raising=False)
    adapter = _AsyncNodes()
    sim = _simulation(adapter)
    job = _job(nnodes=2)
    sim.submit_job(job)
    adapter.respond()

    sim.start_job(job.jobid)
    assert job._nodes_pending is True
    assert sim.async_node_lookups == 1
    # Nothing written yet, and no blocking lookup was made.
    assert dft.events == []
    assert "nodelist_lookup" not in adapter.calls

    adapter.answer({job.jobid: [3, 4]})
    assert sim._node_lookups_pending == 0
    assert job.allocated_nodes == [3, 4]
    assert [(e[0], e[3]) for e in dft.events] == [("job_start", "3"), ("job_start", "4")]


def test_completion_before_the_node_reply_is_written_by_the_reply(monkeypatch):
    from flux_fiction._core import engine

    dft = _FakeDft()
    monkeypatch.setattr(engine, "_dft_available", True)
    monkeypatch.setattr(engine, "dftracer", dft, raising=False)
    adapter = _AsyncNodes()
    sim = _simulation(adapter)
    job = _dft_job(sim, adapter)
    job._nodes_pending = True
    sim._node_lookups_pending += 1
    adapter.nodelist_lookup_async(job.jobid, lambda n, job=job: sim._on_job_nodes(job, n))

    sim.current_time = 65.0
    sim.complete_job(job)
    assert dft.events == []  # held for the node list

    adapter.answer({job.jobid: [7]})
    assert [(e[0], e[3]) for e in dft.events] == [("job_start", "7"), ("job_complete", "7")]


class _AsyncKvs(MockAdapter):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.kvs_requests: deque = deque()

    def supports_async_kvs_stats(self) -> bool:
        return True

    def get_kvs_stats_async(self, callback) -> None:
        self.kvs_requests.append(callback)

    def get_kvs_stats(self):
        raise AssertionError("the blocking KVS stats path must not be used")


def test_kvs_stats_sample_does_not_block_and_keeps_its_sim_time(tmp_path):
    adapter = _AsyncKvs()
    sim = Simulation(adapter, events.EventList(), {}, output_dir=None)
    adapter.open(sim)
    sim.current_time = 10.0
    sim.sample_kvs_stats()
    sim.current_time = 20.0
    sim.sample_kvs_stats()
    assert sim.kvs_samples == [] and sim._kvs_stats_pending == 2

    # Answers arrive later (here out of order); each keeps its request time.
    second, first = adapter.kvs_requests.pop(), adapter.kvs_requests.pop()
    second({"dbfile_size": 200, "object_count": 2})
    first(RuntimeError("module not loaded"))
    assert sim._kvs_stats_pending == 0
    out = tmp_path / "kvs.csv"
    sim.dump_kvs_timeseries(str(out))
    lines = out.read_text().splitlines()
    assert lines == ["time,dbfile_size,object_count", "10.0,,", "20.0,200,2"]


def test_kvs_stats_sync_path_unchanged_for_plain_adapters():
    adapter = MockAdapter()
    sim = Simulation(adapter, events.EventList(), {}, output_dir=None)
    adapter.open(sim)
    sim.current_time = 3.0
    sim.sample_kvs_stats()
    assert sim.kvs_samples == [{"time": 3.0, "dbfile_size": 0, "object_count": 0}]
