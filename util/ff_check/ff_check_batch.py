#!/usr/bin/env python3
"""Run ff_check over every run directory under a campaign root.

    ff_check_batch.py CAMPAIGN_ROOT --out-dir DIR [--config thresholds.toml]
                      [--expect expect.json] [--max-depth 8] [--jobs N]

Finds run dirs by a depth-limited walk (never an unbounded find): a run dir is
one holding child/status.json or child/output/job_transitions.csv (ensemble
layout) or jobs.csv (new layout); the walk stops descending at a run dir and
skips analysis/, dftracer/, generated/, output/ and anything unreadable.

Writes DIR/<run>/check.json per run and DIR/summary.csv with one row per run:
run, run_dir, C1..C12 status. Also DIR/replays.json: runs grouped by experiment
(see ff_replays.py); FCFS groups must be identical, backfilling groups report spread. C2 also fails in the summary (and in that run's
check.json) when two runs record the same trace dir.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sys
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ff_check  # noqa: E402
import ff_replays  # noqa: E402

SKIP = {"analysis", "dftracer", "generated", "output", "samples", "logs", "__pycache__", ".git"}


def is_run_dir(p: Path) -> bool:
    return ((p / "child" / "status.json").is_file() or (p / "child" / "output" / "job_transitions.csv").is_file()
            or (p / "jobs.csv").is_file())


def find_runs(root, max_depth=8):
    root = Path(root).resolve()
    out = []

    def walk(p: Path, depth: int):
        if ff_check.is_locked(p) or not os.access(p, os.R_OK | os.X_OK):
            return
        if is_run_dir(p):
            out.append(p)
            return
        if depth >= max_depth:
            return
        try:
            with os.scandir(p) as it:
                kids = sorted(e.name for e in it if e.is_dir(follow_symlinks=False) and e.name not in SKIP)
        except OSError:
            return
        for k in kids:
            walk(p / k, depth + 1)

    walk(root, 0)
    return out


def slug(root: Path, run: Path) -> str:
    rel = os.path.relpath(run, root)
    return re.sub(r"[^A-Za-z0-9_.-]+", "__", rel)


def _one(args):
    run, dest, cfg_path, expect = args
    cfg = ff_check.load_config(cfg_path)
    try:
        out = ff_check.check_run(str(run), cfg, expect)
    except BaseException as e:  # keep the batch going; record the failure
        out = {"run_dir": str(run), "error": "%s: %s" % (type(e).__name__, e),
               "criteria": {c: {"status": ff_check.NE, "reason": "checker error"} for c in ff_check.CRITERIA}}
    out["config_file"] = str(cfg_path or ff_check.DEFAULT_CONFIG)
    dest.parent.mkdir(parents=True, exist_ok=True)
    with open(dest, "w") as fh:
        json.dump(out, fh, indent=2, default=str)
        fh.write("\n")
    return str(run), str(dest)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("root")
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--config")
    ap.add_argument("--expect")
    ap.add_argument("--max-depth", type=int, default=8)
    ap.add_argument("--jobs", type=int, default=4)
    a = ap.parse_args(argv)
    root = Path(a.root).resolve()
    if ff_check.is_locked(root):
        raise SystemExit("refusing to open locked clean-room path %s" % root)
    expect = ff_check.load_json(a.expect) if a.expect else None
    runs = find_runs(root, a.max_depth)
    if not runs:
        raise SystemExit("no run dirs found under %s (max depth %d)" % (root, a.max_depth))
    out_dir = Path(a.out_dir)
    tasks = [(r, out_dir / slug(root, r) / "check.json", a.config, expect) for r in runs]
    with ProcessPoolExecutor(max_workers=max(1, a.jobs)) as ex:
        done = list(ex.map(_one, tasks))

    results = []
    for run, dest in done:
        with open(dest) as fh:
            results.append((run, dest, json.load(fh)))
    # C2: a trace dir recorded by more than one run is not unique.
    by_dir = defaultdict(list)
    for run, dest, out in results:
        td = out.get("criteria", {}).get("C2", {}).get("trace_dir")
        if td:
            by_dir[td].append(run)
    for run, dest, out in results:
        c2 = out.get("criteria", {}).get("C2", {})
        td = c2.get("trace_dir")
        if td and len(by_dir[td]) > 1:
            c2["status"] = ff_check.FAIL
            c2["reason"] = "trace_dir %s is shared with %d other run(s)" % (td, len(by_dir[td]) - 1)
            c2["trace_dir_shared_with"] = [r for r in by_dir[td] if r != run]
            with open(dest, "w") as fh:
                json.dump(out, fh, indent=2, default=str)
                fh.write("\n")

    summary = out_dir / "summary.csv"
    with open(summary, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["run", "run_dir", "check_json"] + ff_check.CRITERIA)
        for run, dest, out in sorted(results):
            w.writerow([slug(root, Path(run)), run, dest] +
                       [out.get("criteria", {}).get(c, {}).get("status", ff_check.NE) for c in ff_check.CRITERIA])
    counts = defaultdict(lambda: defaultdict(int))
    for _, _, out in results:
        for c in ff_check.CRITERIA:
            counts[c][out.get("criteria", {}).get(c, {}).get("status", ff_check.NE)] += 1
    replays = ff_replays.compare([r for r, _, _ in sorted(results)], ff_check.load_config(a.config))
    with open(out_dir / "replays.json", "w") as fh:
        json.dump(replays, fh, indent=2, default=str)
        fh.write("\n")
    print("%d runs -> %s" % (len(results), summary))
    for g in replays:
        e = g["experiment"]
        print("  replays %-6s %s/%s/%s n=%d max_wait_spread=%s" % (g["status"], e["queue_policy"], e["match_policy"],
              e["fluxion_variant"], g["n_runs"], g.get("max_wait_spread_s")))
    for c in ff_check.CRITERIA:
        print("  %-4s pass=%d fail=%d not_evaluable=%d" % (c, counts[c]["pass"], counts[c]["fail"], counts[c]["not_evaluable"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
