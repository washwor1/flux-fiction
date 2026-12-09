"""Jobs still held by sim-exec when the engine stops are released (finish + final release),
so `flux start`'s cleanup (`flux cancel --all`, `flux queue idle`) can finish and the
broker exits instead of hanging."""
import pytest

pytest.importorskip("flux")

from flux_fiction._adapters.flux.adapter import FluxAdapter  # noqa: E402
from flux_fiction._core import engine  # noqa: E402


class _Handle:
    def __init__(self):
        self.sent = []

    def respond(self, msg, payload=None):
        self.sent.append((msg, payload))


def _adapter():
    a = FluxAdapter()
    a._handle = _Handle()
    return a


def test_release_unfinished_finishes_running_and_unstarted_jobs():
    a = _adapter()
    a._pending_complete_msgs[11] = "msg-running"
    a._pending_start_msgs[12] = "msg-unstarted"
    a._pending_start_msgs[13] = None          # already answered elsewhere: skipped
    assert a.release_unfinished() == 2
    by_job = {}
    for msg, p in a._handle.sent:
        by_job.setdefault(p["id"], []).append((msg, p["type"]))
    assert by_job[11] == [("msg-running", "finish"), ("msg-running", "release")]
    assert by_job[12] == [("msg-unstarted", "start"), ("msg-unstarted", "finish"), ("msg-unstarted", "release")]
    rel = [p for _, p in a._handle.sent if p["type"] == "release"]
    assert all(p["data"] == {"ranks": "all", "final": True} for p in rel)
    fin = [p for _, p in a._handle.sent if p["type"] == "finish"]
    assert all(p["data"]["status"] == FluxAdapter.RELEASE_WAIT_STATUS for p in fin)
    assert not a._pending_start_msgs and not a._pending_complete_msgs
    assert a.release_unfinished() == 0       # idempotent


def test_engine_run_releases_even_when_the_run_raises(monkeypatch):
    a = _adapter()
    a._pending_complete_msgs[21] = "m"

    def boom(*args, **kwargs):
        raise RuntimeError("postprocess failed")

    monkeypatch.setattr(engine, "_run", boom)
    with pytest.raises(RuntimeError):
        engine.run(object(), a)
    assert [p["type"] for _, p in a._handle.sent] == ["finish", "release"]
