"""FF_LAG_PROFILE lag probe: heartbeat gaps, stall samples, start records."""
import json
import time

from flux_fiction._core.lagprobe import LagProbe


class _Adapter:
    def __init__(self):
        self.cb = None
        self.stopped = False

    def start_timer(self, period_s, cb):
        self.cb = cb
        return object()

    def stop_timer(self, w):
        self.stopped = True


def test_gap_sample_and_dump(tmp_path):
    a = _Adapter()
    p = LagProbe(a, str(tmp_path / "lag.json"), gap_record_s=0.02,
                 stall_sample_s=0.03, sample_every_s=0.005)
    p.start()
    a.cb()                      # on-time tick
    time.sleep(0.12)            # main thread "busy": heartbeat overdue
    a.cb()                      # late tick -> one gap
    p.record_start(42)
    p.stop_and_dump()
    d = json.load(open(tmp_path / "lag.json"))
    assert a.stopped
    assert len(d["gaps"]) == 1 and d["gaps"][0][1] - d["gaps"][0][0] >= 0.1
    assert d["samples"], "sampler should catch the stalled main thread"
    assert any("test_gap_sample_and_dump" in fr for fr in d["samples"][0][2])
    assert d["starts"][0][0] == "42"
