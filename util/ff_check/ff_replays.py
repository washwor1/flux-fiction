#!/usr/bin/env python3
"""Compare replays of the same experiment: FCFS must be identical, backfilling reports spread.

    ff_replays.py RUN_DIR RUN_DIR ... [--config thresholds.toml] [--out replays.json]

Runs are grouped into one experiment when they agree on: queue policy, match
policy, Fluxion variant, start_time_source, clock mode/rate, Gate 3 switch,
No-Core, and input identity (provenance input.sha256; for old runs, the task's
shake seed plus rabbit settings). A group with two or more runs is a replay set.

Per group, each job (by trace_idx) gets its wait = START - SUBMIT in every run;
the job's spread is max - min across runs. Reported: max spread, jobs whose
spread exceeds ``[replays] tie_tol_s``, mean wait and makespan per run.

  * FCFS ("fcfs" policy): status ``pass`` when max spread <= ``fcfs_max_spread_s``,
    else ``fail`` (FCFS has no backfill, so replays should not diverge).
  * backfilling policies: status ``report`` -- spread is a measurement, not a defect.
  * a group with one run: status ``single`` (nothing to compare).
"""
from __future__ import annotations

import argparse
import json
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ff_check  # noqa: E402


def _cfg_get(run, *keys):
    for k in keys:
        v = run.config.get(k)
        if v not in (None, ""):
            return v
    return None


def experiment_key(run):
    prov = run.provenance or {}
    pc = prov.get("config", {}) or {}
    ps = prov.get("scheduler", {}) or {}
    task = run.task or {}
    inp = (prov.get("input") or {}).get("sha256")
    if not inp:
        if task.get("shake_seed") is not None:
            inp = "seed=%s rj=%s rc=%s rd=%s" % (task.get("shake_seed"), task.get("rabbit_job_percentage"),
                                                 task.get("rabbit_ceiling_percentage"), task.get("rabbit_distribution"))
        else:
            inp = "trace=%s" % Path(str(_cfg_get(run, "job_traces") or "?")).name
    return (
        ("queue_policy", str(ps.get("queue_policy") or run.policy())),
        ("match_policy", str(ps.get("match_policy") or _cfg_get(run, "match_policy") or task.get("match_policy"))),
        ("fluxion_variant", str(pc.get("fluxion_variant") or _cfg_get(run, "fluxion_variant") or task.get("fluxion_variant"))),
        ("start_time_source", str(pc.get("start_time_source") or _cfg_get(run, "start_time_source"))),
        ("clock_mode", str(pc.get("clock_mode") or _cfg_get(run, "clock_mode") or "quiescence")),
        ("clock_rate", str(pc.get("clock_rate") or _cfg_get(run, "clock_rate"))),
        ("disable_gate3", str(bool(pc.get("disable_gate3") or _cfg_get(run, "disable_gate3")))),
        ("omit_core_resources", str(bool(pc.get("omit_core_resources") or _cfg_get(run, "omit_core_resources")))),
        ("input", str(inp)),
    )


def _waits(run):
    out = {}
    for j in (run.jobs or {}).values():
        if j["trace_idx"] is None or j["start"] is None or j["submit"] is None:
            continue
        out[j["trace_idx"]] = j["start"] - j["submit"]
    return out


def _makespan(run):
    js = [j for j in (run.jobs or {}).values() if j["submit"] is not None and j["finish"] is not None]
    if not js:
        return None
    return max(j["finish"] for j in js) - min(j["submit"] for j in js)


def compare(run_dirs, cfg):
    t = cfg.get("replays", {})
    fcfs_tol = float(t.get("fcfs_max_spread_s", 0.5))
    tie = float(t.get("tie_tol_s", 0.5))
    groups = {}
    for rd in run_dirs:
        run = ff_check.Run(rd)
        groups.setdefault(experiment_key(run), []).append(run)
    out = []
    for key, runs in sorted(groups.items()):
        kd = dict(key)
        waits = [_waits(r) for r in runs]
        rec = {"experiment": kd, "n_runs": len(runs), "runs": [str(r.run_dir) for r in runs],
               "mean_wait_s": [ff_check.rnd(statistics.mean(w.values())) if w else None for w in waits],
               "makespan_s": [ff_check.rnd(_makespan(r)) for r in runs],
               "jobs_per_run": [len(w) for w in waits]}
        if len(runs) < 2:
            rec.update(status="single", reason="one run; nothing to compare")
            out.append(rec)
            continue
        common = set.intersection(*(set(w) for w in waits))
        spreads = {i: max(w[i] for w in waits) - min(w[i] for w in waits) for i in common}
        worst = sorted(spreads.items(), key=lambda kv: -kv[1])
        mx = worst[0][1] if worst else None
        rec.update(
            jobs_compared=len(common),
            jobs_missing_in_some_run=len(set.union(*(set(w) for w in waits)) - common),
            max_wait_spread_s=ff_check.rnd(mx),
            jobs_with_spread_over_tie=sum(1 for v in spreads.values() if v > tie),
            worst_trace_idx=[{"trace_idx": i, "spread_s": ff_check.rnd(v)} for i, v in worst[:10]],
        )
        ms = [m for m in rec["mean_wait_s"] if m is not None]
        if ms:
            rec["mean_wait_range_s"] = [min(ms), max(ms)]
        if kd["queue_policy"].lower() == "fcfs":
            bad = mx is None or mx > fcfs_tol or rec["jobs_missing_in_some_run"]
            rec.update(status="fail" if bad else "pass",
                       threshold={"fcfs_max_spread_s": fcfs_tol},
                       reason=None if not bad else "FCFS replays diverge (max wait spread %s s, %d jobs missing)"
                       % (rec["max_wait_spread_s"], rec["jobs_missing_in_some_run"]))
        else:
            rec.update(status="report", threshold={"tie_tol_s": tie},
                       reason="backfilling policy: spread is reported, not judged")
        out.append(rec)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("runs", nargs="+")
    ap.add_argument("--config")
    ap.add_argument("--out")
    a = ap.parse_args(argv)
    res = compare(a.runs, ff_check.load_config(a.config))
    text = json.dumps(res, indent=2, default=str)
    if a.out:
        Path(a.out).write_text(text + "\n")
    else:
        print(text)
    return 1 if any(r["status"] == "fail" for r in res) else 0


if __name__ == "__main__":
    sys.exit(main())
