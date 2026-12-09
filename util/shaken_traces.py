#!/usr/bin/env python3
"""Generate the shaken traces of an ensemble spec and checksum them.

Uses the ensemble's own ``materialize_task_inputs`` (rabbit requests off), so a
trace written here is byte-identical to the one a campaign task would run.

    shaken_traces.py checksum SPEC.toml [--seeds 91001-91010]
        print "<seed> <sha256>" per seed (nothing written). Run it on two hosts
        and diff the output: the same seed must give the same trace everywhere
        (flux-fiction#52).

    shaken_traces.py freeze SPEC.toml OUT_DIR [--seeds ...] [--name W1]
        write OUT_DIR/<name>-s<seed>.csv for each seed plus OUT_DIR/MANIFEST-<name>.sha256
        (sha256sum format) and OUT_DIR/PROVENANCE.json. Refuses to overwrite.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from flux_fiction.ensemble.campaign import materialize_task_inputs
from flux_fiction.ensemble.config import load_campaign_spec
from flux_fiction.ensemble.trace import load_normalized_trace


def _parse_seeds(text: str | None, spec) -> list[int]:
    if not text:
        base = int(spec.shake.seed)
        return [base + i for i in range(int(spec.shake.duplicates))]
    seeds: list[int] = []
    for part in text.split(","):
        if "-" in part:
            lo, hi = part.split("-", 1)
            seeds.extend(range(int(lo), int(hi) + 1))
        else:
            seeds.append(int(part))
    return seeds


def _task(spec, seed: int) -> dict:
    return {
        "shake_seed": seed,
        "rabbit_seed": 0,
        "rabbit_job_percentage": 0,
        "rabbit_ceiling_percentage": 0,
        "rabbit_distribution": spec.rabbit.distribution,
        "queue_policy": spec.grid.queue_policies[0],
        "match_policy": spec.grid.match_policies[0],
        "fluxion_variant": None,
    }


def _generate(spec, seed: int, base_rows, workdir: Path) -> Path:
    task_dir = workdir / f"s{seed}"
    task_dir.mkdir(parents=True, exist_ok=True)
    paths = materialize_task_inputs(spec, _task(spec, seed), task_dir, base_rows=base_rows)
    return Path(paths.get("trace", task_dir / "trace.csv")) if isinstance(paths, dict) else task_dir / "trace.csv"


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _base_rows(spec):
    return load_normalized_trace(
        spec.input.trace,
        trace_format=spec.input.trace_format,
        slice_start=spec.input.slice_start,
        slice_count=spec.input.slice_count,
        cpus_per_node=spec.input.cpus_per_node,
        rabbit_field=spec.rabbit.field_name,
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["checksum", "freeze"])
    ap.add_argument("spec")
    ap.add_argument("out_dir", nargs="?")
    ap.add_argument("--seeds")
    ap.add_argument("--name", default=None)
    args = ap.parse_args(argv)

    spec = load_campaign_spec(args.spec)
    seeds = _parse_seeds(args.seeds, spec)
    base_rows = _base_rows(spec)
    name = args.name or spec.campaign.name

    with tempfile.TemporaryDirectory(prefix="shaken-") as tmp:
        tmpdir = Path(tmp)
        results = []
        for seed in seeds:
            trace = _generate(spec, seed, base_rows, tmpdir)
            results.append((seed, trace, _sha256(trace)))

        if args.mode == "checksum":
            for seed, _, digest in results:
                print(f"{seed} {digest}")
            return 0

        if not args.out_dir:
            ap.error("freeze needs OUT_DIR")
        out = Path(args.out_dir)
        out.mkdir(parents=True, exist_ok=True)
        manifest = out / f"MANIFEST-{name}.sha256"
        targets = [out / f"{name}-s{seed}.csv" for seed, _, _ in results]
        clash = [str(p) for p in targets + [manifest] if p.exists()]
        if clash:
            print("refusing to overwrite: " + ", ".join(clash), file=sys.stderr)
            return 2
        lines = []
        for (seed, trace, digest), target in zip(results, targets):
            shutil.copyfile(trace, target)
            if _sha256(target) != digest:
                print(f"copy mismatch for {target}", file=sys.stderr)
                return 3
            lines.append(f"{digest}  {target.name}\n")
        manifest.write_text("".join(lines), encoding="utf-8")
        src = Path(__file__).resolve().parents[1]
        try:
            commit = subprocess.run(["git", "-C", str(src), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
            dirty = bool(subprocess.run(["git", "-C", str(src), "status", "--porcelain", "--", "src"], capture_output=True, text=True).stdout.strip())
        except OSError:
            commit, dirty = "unknown", None
        prov = {
            "name": name,
            "spec": str(Path(args.spec).resolve()),
            "spec_sha256": _sha256(Path(args.spec)),
            "input_trace": str(spec.input.trace),
            "input_trace_sha256": _sha256(Path(spec.input.trace)),
            "slice_start": spec.input.slice_start,
            "slice_count": spec.input.slice_count,
            "shake": {
                "attributes": list(spec.shake.attributes),
                "job_percentage": spec.shake.job_percentage,
                "degree_seconds": spec.shake.degree_seconds,
                "relative_cap_percent": spec.shake.relative_cap_percent,
                "relative_degree_percent": spec.shake.relative_degree_percent,
                "max_nodes": spec.shake.max_nodes,
            },
            "seeds": seeds,
            "rabbit": "off (rabbit_job_percentage=0)",
            "flux_fiction_commit": commit,
            "flux_fiction_src_dirty": dirty,
            "host": socket.gethostname(),
            "tz_env": os.environ.get("TZ"),
            "python": platform.python_version(),
            "created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        (out / f"PROVENANCE-{name}.json").write_text(json.dumps(prov, indent=1) + "\n", encoding="utf-8")
        for line in lines:
            print(line, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
