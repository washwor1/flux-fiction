"""flux-fiction#52: the same shake seed must give the same trace on every host.

The shaker wrote a shaken job's ``t_submit`` with a naive ``datetime.timestamp()``
(host-local zone) while the engine reads unshaken ``Submit`` strings as UTC, so
on a non-UTC host every interarrival-shaken job moved by the UTC offset. The
host is simulated here by the TZ environment variable of a child interpreter.
"""
from __future__ import annotations

import hashlib
import os
import subprocess
import sys
import textwrap
from pathlib import Path

from flux_fiction._core.models import _parse_submit_time
from flux_fiction.ensemble.trace import apply_shake

SRC = Path(__file__).resolve().parents[1]

ROWS = [
    {
        "JobID": str(i),
        "NNodes": "1",
        "NCPUS": "96",
        "NGPUS": "0",
        "Timelimit": "01:00:00",
        "Submit": "2026-04-20T00:%02d:00" % i,
        "Elapsed": "00:10:00",
    }
    for i in range(40)
]

CHILD = textwrap.dedent(
    """
    import hashlib, json, sys, tempfile, pathlib
    from flux_fiction.ensemble.trace import apply_shake, write_trace_csv
    rows = json.loads(sys.stdin.read())
    out = apply_shake(rows, seed=91001, attributes=["interarrival", "runtime", "nodes"],
                      job_percentage=50, degree_seconds=60, relative_degree_percent=5,
                      max_nodes=128)
    with tempfile.TemporaryDirectory() as d:
        p = pathlib.Path(d) / "trace.csv"
        write_trace_csv(p, out)
        print(hashlib.sha256(p.read_bytes()).hexdigest())
    """
)


def _checksum_under(tz: str) -> str:
    import json

    env = dict(os.environ, TZ=tz, PYTHONPATH=str(SRC))
    proc = subprocess.run(
        [sys.executable, "-c", CHILD],
        input=json.dumps(ROWS),
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    return proc.stdout.strip()


def test_same_seed_same_trace_across_timezones():
    digests = {tz: _checksum_under(tz) for tz in ("UTC", "America/Los_Angeles", "Asia/Tokyo")}
    assert len(set(digests.values())) == 1, digests


def test_shaken_t_submit_is_utc_like_unshaken_submit():
    out = apply_shake(ROWS, seed=91001, attributes=["interarrival"], job_percentage=50, degree_seconds=60)
    shaken = [r for r in out if r.get("t_submit")]
    assert shaken
    for row in shaken:
        # t_submit and the (shaken) Submit string must name the same instant.
        from_string = _parse_submit_time({"Submit": row["Submit"]})
        assert abs(float(row["t_submit"]) - from_string) < 1e-3, row
    # Every job stays within degree_seconds of its unshaken submit time.
    for before, after in zip(ROWS, out):
        delta = _parse_submit_time(after) - _parse_submit_time(before)
        assert abs(delta) <= 60.0 + 1e-6, (before, after)
