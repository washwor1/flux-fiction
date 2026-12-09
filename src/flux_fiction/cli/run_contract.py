"""Per-run output contract (IPDPS revision, E0 onward).

After a run, ``run_ff`` calls :func:`write_run_contract` so every run directory
holds, next to the engine's own outputs:

    config.toml          the exact flux-fiction config the run loaded
    input.csv            the job trace it replayed, with input.csv.sha256
    provenance.json      code, builds, clock and scheduler settings, host
    jobs.csv             one row per job on the emulated clock, plus the
                         real (monotonic) time the job was started
    wall_time.json       real wall time of the emulation loop
    dftracer/            the merged unified-trace.pfw.gz (link when it was
                         written outside the run directory)

Provenance values come from the run's own config and environment. The
ensemble worker exports what only it knows (``FF_*`` variables below).
"""
from __future__ import annotations

import csv
import hashlib
import json
import os
import shutil
import socket
import subprocess
import time
from pathlib import Path
from typing import Any

try:  # Python 3.11+
    import tomllib
except ModuleNotFoundError:  # pragma: no cover
    tomllib = None  # type: ignore[assignment]

# Exported by the ensemble worker / site env when known.
PROVENANCE_ENV = {
    "build_id": "FF_BUILD_ID",
    "flux_fiction_commit": "FF_FLUX_FICTION_COMMIT",
    "fluxion_commit": "FF_FLUXION_COMMIT",
    "fluxion_build": "FF_FLUXION_BUILD",
    "flux_core_commit": "FF_FLUX_CORE_COMMIT",
    "libfaketime_commit": "FF_LIBFAKETIME_COMMIT",
    "container_image": "FLUX_FICTION_CONTAINER_IMAGE",
    "container_image_digest": "FF_CONTAINER_IMAGE_DIGEST",
    "build_type": "FF_BUILD_TYPE",
    "campaign": "FF_CAMPAIGN",
    "task_id": "FF_TASK_ID",
}


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def _run(cmd: list[str], env: dict[str, str] | None = None) -> str:
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=30, env=env)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return out.stdout.strip() if out.returncode == 0 else ""


def _git_commit(src_root: Path) -> dict[str, Any]:
    commit = _run(["git", "-C", str(src_root), "rev-parse", "HEAD"])
    if commit:
        dirty = bool(_run(["git", "-C", str(src_root), "status", "--porcelain", "--untracked-files=no"]))
        return {"commit": commit, "dirty": dirty, "commit_source": "git"}
    # A `git archive` snapshot has no .git; campaigns run from one record the
    # commit in a COMMIT file at the snapshot root (src_root or its parent).
    # An archive cannot carry uncommitted changes, so it is clean.
    for d in (src_root, src_root.parent):
        f = d / "COMMIT"
        if f.is_file():
            text = f.read_text().strip()
            if text:
                return {"commit": text.split()[0], "dirty": False, "commit_source": str(f)}
    return {"commit": None, "dirty": None, "commit_source": None}


def _flux_versions(env: dict[str, str]) -> dict[str, str]:
    clean = {k: v for k, v in env.items() if k != "LD_PRELOAD" and not k.startswith("FAKETIME")}
    text = _run(["flux", "version"], env=clean)
    versions = {}
    for line in text.splitlines():
        if ":" in line:
            key, _, value = line.partition(":")
            versions[key.strip()] = value.strip()
    return versions


def _load_cfg(config_path: Path) -> dict[str, Any]:
    if tomllib is None:
        return {}
    with open(config_path, "rb") as f:
        doc = tomllib.load(f)
    return dict(doc.get("flux_fiction", doc))


def _scheduler_settings(config_json: str | None) -> dict[str, Any]:
    if not config_json or not Path(config_json).exists():
        return {}
    data = json.loads(Path(config_json).read_text(encoding="utf-8"))
    qm = data.get("sched-fluxion-qmanager", {}) or {}
    rs = data.get("sched-fluxion-resource", {}) or {}
    return {
        "queue_policy": qm.get("queue-policy"),
        "queue_params": qm.get("queue-params"),
        "policy_params": qm.get("policy-params"),
        "match_policy": rs.get("match-policy"),
        "match_format": rs.get("match-format"),
        "jgf_shorthand": rs.get("match-format") == "jgf_shorthand",
        "prune_filters": rs.get("prune-filters"),
    }


def _fluxion_module_info(env: dict[str, str], variant: str | None) -> dict[str, Any]:
    info: dict[str, Any] = {"variant": variant}
    stage = env.get("FLUX_FICTION_FLUXION_STAGE_ROOT")
    if stage and variant:
        prefix = Path(stage) / variant
        info["staged_prefix"] = str(prefix)
        for name in ("sched-fluxion-resource", "sched-fluxion-qmanager"):
            so = prefix / "lib" / "flux" / "modules" / f"{name}.so"
            if so.exists():
                info[f"{name}.so_sha256"] = sha256_file(so)
    return info


def _copy_if_needed(src: Path, dst: Path) -> None:
    if src.resolve() == dst.resolve():
        return
    shutil.copyfile(src, dst)


def _f(value: Any) -> str:
    return "" if value in (None, "") else f"{float(value):.6f}"


def write_jobs_csv(output_dir: Path, dest: Path) -> int:
    """Join job_transitions.csv and eventlog.csv into the contract's jobs.csv."""
    trans_path = output_dir / "job_transitions.csv"
    if not trans_path.exists():
        return 0
    events: dict[str, dict[str, str]] = {}
    ev_path = output_dir / "eventlog.csv"
    if ev_path.exists():
        with open(ev_path, newline="") as f:
            for row in csv.DictReader(f):
                events[str(row.get("jobid"))] = row
    rows = []
    with open(trans_path, newline="") as f:
        for row in csv.DictReader(f):
            ev = events.get(str(row.get("jobid")), {})
            rows.append(
                {
                    "jobid": row.get("jobid", ""),
                    "trace_idx": row.get("trace_idx", ""),
                    "nnodes": row.get("nnodes", ""),
                    "submit": row.get("SUBMIT", ""),
                    "alloc": _f(ev.get("alloc")),
                    "start": row.get("START", ""),
                    "end": row.get("FINISH", ""),
                    "flux_start": _f(ev.get("start")),
                    "flux_finish": _f(ev.get("finish")),
                    "flux_free": _f(ev.get("free")),
                    "flux_observed_start": row.get("FLUX_OBSERVED_START", ""),
                    "nodelist": row.get("NODELIST", ""),
                    "real_start_s": row.get("REAL_START_MONO", ""),
                }
            )
    fields = [
        "jobid", "trace_idx", "nnodes", "submit", "alloc", "start", "end",
        "flux_start", "flux_finish", "flux_free", "flux_observed_start",
        "nodelist", "real_start_s",
    ]
    with open(dest, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)
    return len(rows)


def write_run_contract(
    *,
    run_root: Path,
    generated_config: Path,
    trace_path: Path,
    env: dict[str, str],
    src_root: Path,
    faketime_mode: str | None,
    faketime_lib: str | None,
    merged_trace: Path | None,
    return_code: int | None,
) -> dict[str, Any]:
    run_root = Path(run_root)
    output_dir = run_root / "output"
    contract: dict[str, Any] = {}

    cfg_dst = run_root / "config.toml"
    _copy_if_needed(Path(generated_config), cfg_dst)
    input_dst = run_root / "input.csv"
    _copy_if_needed(Path(trace_path), input_dst)
    input_sha = sha256_file(input_dst)
    (run_root / "input.csv.sha256").write_text(f"{input_sha}  input.csv\n", encoding="utf-8")

    cfg = _load_cfg(cfg_dst)
    sched = _scheduler_settings(cfg.get("config_json"))

    njobs = write_jobs_csv(output_dir, run_root / "jobs.csv")

    wall_src = output_dir / "wall_time.json"
    if wall_src.exists():
        _copy_if_needed(wall_src, run_root / "wall_time.json")

    if merged_trace is not None and Path(merged_trace).exists():
        dft_dir = run_root / "dftracer"
        merged_trace = Path(merged_trace)
        if merged_trace.parent.resolve() != dft_dir.resolve():
            dft_dir.mkdir(exist_ok=True)
            link = dft_dir / "unified-trace.pfw.gz"
            if not link.exists():
                link.symlink_to(merged_trace)

    env_prov = {key: env.get(var) for key, var in PROVENANCE_ENV.items()}
    faketime_info: dict[str, Any] = {"mode": faketime_mode, "library": faketime_lib}
    if faketime_lib and Path(faketime_lib).exists():
        faketime_info["library_sha256"] = sha256_file(Path(faketime_lib))
    faketime_info["NO_FAKE_STAT"] = env.get("NO_FAKE_STAT")

    provenance = {
        "schema": "ff-run-provenance/1",
        "written_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "host": socket.gethostname(),
        "run_root": str(run_root),
        "return_code": return_code,
        "flux_fiction": {**_git_commit(src_root), "source_root": str(src_root),
                         "commit_env": env_prov.get("flux_fiction_commit")},
        "builds": env_prov,
        "flux_versions_in_container": _flux_versions(env),
        "fluxion": {
            **_fluxion_module_info(env, cfg.get("fluxion_variant")),
            "cancel_refresh": env.get("FLUXION_CANCEL_REFRESH", "default(on)"),
        },
        "scheduler": sched,
        "config": {
            "sha256": sha256_file(cfg_dst),
            "start_time_source": cfg.get("start_time_source", "observed"),
            "clock_mode": cfg.get("clock_mode", "quiescence"),
            "clock_rate": cfg.get("clock_rate"),
            "disable_gate3": bool(cfg.get("disable_gate3", False)) or env.get("FF_DISABLE_GATE3") == "1",
            "dispatch_due_events": bool(cfg.get("dispatch_due_events", True)
                                        and not cfg.get("faketime_frozen", False)),
            "faketime_frozen": bool(cfg.get("faketime_frozen", False)),
            "lag_agnostic_rule": (cfg.get("lag_agnostic_rule", "nodes")
                                  if cfg.get("start_time_source") == "lag_agnostic" else None),
            "omit_core_resources": cfg.get("omit_core_resources", False),
            "exclusive": cfg.get("exclusive"),
            "async_submit": cfg.get("async_submit"),
            "batch_job_starts": cfg.get("batch_job_starts"),
            "account_system_latency": cfg.get("account_system_latency"),
            "nnodes": cfg.get("nnodes"),
            "fluxion_variant": cfg.get("fluxion_variant"),
        },
        "faketime": faketime_info,
        "input": {"path": str(trace_path), "sha256": input_sha},
        "dftracer_unified_trace": str(merged_trace) if merged_trace else None,
        "jobs_csv_rows": njobs,
    }
    (run_root / "provenance.json").write_text(json.dumps(provenance, indent=1, default=str) + "\n", encoding="utf-8")
    contract["provenance"] = str(run_root / "provenance.json")
    contract["jobs_rows"] = njobs
    return contract
