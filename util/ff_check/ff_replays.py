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

  * FCFS ("fcfs" policy): status ``pass`` when every replay schedules the jobs in
    the same order (Flux alloc order; start order if alloc is missing) and the max
    wait spread is <= ``fcfs_max_spread_s``, else ``fail``. Emulated time includes
    the scheduler's real compute time, so waits may drift slightly between
    replays; the order may not.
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
        # runs from before the option existed dispatched one bucket per reply (= False)
        ("dispatch_due_events", str(bool(pc.get("dispatch_due_events", False)))),
        ("lag_agnostic_rule", str(pc.get("lag_agnostic_rule") or _cfg_get(run, "lag_agnostic_rule")
                                  if str(pc.get("start_time_source") or _cfg_get(run, "start_time_source")) == "lag_agnostic"
                                  else None)),
        ("faketime_frozen", str(bool(pc.get("faketime_frozen") or _cfg_get(run, "faketime_frozen")))),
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


def _order(run):
    """trace_idx in the order the jobs were allocated (Flux alloc; else START)."""
    rows = []
    for jid, j in (run.jobs or {}).items():
        if j["trace_idx"] is None:
            continue
        a = (run.flux or {}).get(jid, {}).get("alloc")
        t = a if a is not None else j["start"]
        if t is not None:
            rows.append((t, j["trace_idx"]))
    return [ti for _, ti in sorted(rows)]


def _first_order_mismatch(orders):
    ref = orders[0]
    for k, o in enumerate(orders[1:], start=1):
        for pos, (a, b) in enumerate(zip(ref, o)):
            if a != b:
                return {"run": k, "position": pos, "expected_trace_idx": a, "got_trace_idx": b}
        if len(o) != len(ref):
            return {"run": k, "position": min(len(o), len(ref)), "length_ref": len(ref), "length": len(o)}
    return None


def _makespan(run):
    js = [j for j in (run.jobs or {}).values() if j["submit"] is not None and j["finish"] is not None]
    if not js:
        return None
    return max(j["finish"] for j in js) - min(j["submit"] for j in js)


def compare(run_dirs, cfg):
    t = cfg.get("replays", {})
    fcfs_tol = float(t.get("fcfs_max_spread_s", 1.0))
    same_order = bool(t.get("fcfs_require_same_order", True))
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
            mismatch = _first_order_mismatch([_order(r) for r in runs]) if same_order else None
            rec["order_mismatch"] = mismatch
            why = []
            if mismatch is not None:
                why.append("scheduling order differs (first at position %s)" % mismatch["position"])
            if mx is None or mx > fcfs_tol:
                why.append("max wait spread %s s > %s s" % (rec["max_wait_spread_s"], fcfs_tol))
            if rec["jobs_missing_in_some_run"]:
                why.append("%d jobs missing in some run" % rec["jobs_missing_in_some_run"])
            rec.update(status="fail" if why else "pass",
                       threshold={"fcfs_max_spread_s": fcfs_tol, "fcfs_require_same_order": same_order},
                       reason="; ".join(why) or None)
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
