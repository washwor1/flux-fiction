#!/usr/bin/env python3
"""ff-check: correctness checks C1-C12 for one finished flux-fiction run.

    ff_check.py RUN_DIR [--config thresholds.toml] [--out PATH/check.json]
                [--expect expect.json] [--trace TRACE.csv] [--nnodes N]

Writes check.json: per criterion the status (pass / fail / not_evaluable), the
measured value, the threshold, the offending job ids (capped, with the count),
the inputs used and, for not_evaluable, the reason. A criterion whose inputs
are missing is never passed. A criterion made of several sub-checks fails if
any sub-check fails, and is not_evaluable if none fails but one lacks inputs.

Run layouts read (auto-detected):

  new  RUN_DIR/{jobs.csv, provenance.json, config.toml, input.csv,
       dftracer/unified-trace.pfw.gz, wall_time.json}
  old  ensemble run root RUN_DIR/child/{launch_config.toml, status.json,
       summary.json, output/job_transitions.csv, output/eventlog.csv}, DFTracer
       at summary.json "dftracer_merged_trace" (or child/dftracer/*.pfw.gz).
       RUN_DIR may also be the child directory itself.

Clocks: flux-fiction records (SUBMIT/START/FINISH) and Flux's eventlog are on
the same faked epoch clock, as are DFTracer ts/dur of Fluxion spans and of
flux-fiction's faketime_advance. sched_loop_active spans also carry real_ns
(the host real clock read around libfaketime), which is how faked time is
separated from real time (as in ff-schedloop-scaling-20261002/scripts/analyze.py).
"""
from __future__ import annotations

import argparse
import bisect
from array import array
import csv
import datetime as _dt
import glob
import gzip
import json
import math
import os
import re
import sys
import tomllib
from collections import defaultdict
from pathlib import Path

import numpy as np

VERSION = "0.3"
HERE = Path(__file__).resolve().parent
DEFAULT_CONFIG = HERE / "thresholds.toml"
CRITERIA = ["C%d" % i for i in range(1, 13)]
NAMES = {
    "C1": "run complete",
    "C2": "provenance",
    "C3": "recorded start = Flux alloc",
    "C4": "scheduler agrees with flux-fiction",
    "C5": "no clock advance inside open Fluxion spans / RPCs",
    "C6": "no start before submit or triggering event",
    "C7": "finish - start = prescribed runtime",
    "C8": "backfill never delays a reservation ahead",
    "C9": "Fluxion now = emulated time",
    "C10": "no node allocated to two jobs at once",
    "C11": "time never backward; submits match trace",
    "C12": "busy nodes <= graph nodes",
}
PASS, FAIL, NE = "pass", "fail", "not_evaluable"

# Clean-room folders that must never be opened (mode 000 on purpose).
LOCKED = (
    "/p/lustre5/ashworth12/ff-rabbit-rerun-20261109/analysis",
    "/p/lustre5/ashworth12/ff-divergence-qfix-20261115/analysis",
)


def is_locked(path) -> bool:
    p = os.path.abspath(str(path))
    return any(p == l or p.startswith(l + "/") for l in LOCKED)


# --------------------------------------------------------------------------
# small helpers
# --------------------------------------------------------------------------
F58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def jobid_int(x):
    """Flux job id as an int, from decimal or f58 ('f'/'ƒ' prefix). None if not an id."""
    if x is None:
        return None
    s = str(x).strip()
    if not s:
        return None
    if s.isdigit():
        return int(s)
    if s[0] in ("f", "ƒ"):
        v = 0
        for c in s[1:]:
            i = F58.find(c)
            if i < 0:
                return None
            v = v * 58 + i
        return v
    return None


def fnum(x):
    if x is None:
        return None
    if isinstance(x, (int, float)):
        return None if (isinstance(x, float) and math.isnan(x)) else float(x)
    s = str(x).strip()
    if s == "" or s.lower() in ("nan", "none", "null"):
        return None
    try:
        v = float(s)
    except ValueError:
        return None
    return None if math.isnan(v) else v


def load_json(path):
    try:
        with open(path) as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def load_toml(path):
    try:
        with open(path, "rb") as fh:
            return tomllib.load(fh)
    except (OSError, tomllib.TOMLDecodeError):
        return None


def first_existing(*paths):
    for p in paths:
        if p is not None and Path(p).is_file() and not is_locked(p):
            return Path(p)
    return None


def expand_hostlist(text):
    """'1,2,5' -> ['1','2','5']; 'tuo[1-3,7]' -> ['tuo1','tuo2','tuo3','tuo7']."""
    if text is None:
        return []
    text = str(text).strip().strip('"')
    if not text:
        return []
    parts, depth, cur = [], 0, ""
    for ch in text:
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
        if ch in ", " and depth == 0:
            if cur:
                parts.append(cur)
            cur = ""
        else:
            cur += ch
    if cur:
        parts.append(cur)
    out = []
    for p in parts:
        m = re.match(r"^(.*)\[([^\]]+)\](.*)$", p)
        if not m:
            out.append(p)
            continue
        pre, body, post = m.groups()
        for rng in body.split(","):
            if "-" in rng:
                lo, hi = rng.split("-", 1)
                width = len(lo)
                for i in range(int(lo), int(hi) + 1):
                    out.append("%s%0*d%s" % (pre, width, i, post))
            else:
                out.append(pre + rng + post)
    return out


# --------------------------------------------------------------------------
# run loading
# --------------------------------------------------------------------------
JOB_ALIASES = {
    "jobid": ["jobid", "id", "job_id"],
    "trace_idx": ["trace_idx", "trace_index"],
    "nnodes": ["nnodes", "NNodes"],
    "submit": ["submit", "SUBMIT"],
    "start": ["start", "START"],
    "finish": ["end", "finish", "FINISH"],
    "flux_observed_start": ["FLUX_OBSERVED_START", "flux_observed_start"],
    "nodelist": ["nodelist", "NODELIST"],
    # new layout carries Flux's alloc (emulated) and its real-time stamp
    "alloc": ["alloc", "ALLOC", "flux_alloc"],
    "free": ["free", "FREE", "flux_free"],
    "real_alloc": ["real_alloc", "alloc_real", "REAL_ALLOC", "alloc_real_time"],
    "reserved_at": ["reserved_at", "t_estimate", "reservation", "reserved_start"],
}


def _pick(row, key):
    for k in JOB_ALIASES[key]:
        if k in row and row[k] not in (None, ""):
            return row[k]
    return None


class DFT:
    """What the checks need from a DFTracer trace, gathered in one streaming pass.

    Fluxion spans are kept in compact arrays (a 10k-job run has ~30M events).
    """

    def __init__(self):
        self.paths = []
        self.n_events = 0
        self.advances = []          # (ts_s, dur_s, target_sim_s) in emission order
        self.span_names = []        # name table for span_name indices
        self.span_name = array("i")
        self.span_ts = array("d")
        self.span_dur = array("d")
        self.span_jid = array("q")  # -1 = none
        self.span_real = array("d")  # nan = none
        self.match_alloc = {}       # jobid_int -> (ts_s, end_s) handle_match_success ALLOCATED (first)
        self.cancel_ts = []         # cancel_request_cb start times
        self.complete_dur = {}      # jobid_int -> runtime_s from job_complete
        self.submit_ts = {}         # trace_idx -> ts_s from job_submit
        self.reservations = []      # (jobid_int, ts_s, at_s)
        self.reserved_events = 0
        self.thread_backward = []   # (source, pid, tid, name, end_s, prev_end_s, prev_name)
        self.has_flux_fiction = False
        self.has_fluxion = False
        self.scales = set()

    def spans(self, names):
        """numpy arrays (name_idx, ts, dur, jobid, real) of spans whose name is in names."""
        idx = [i for i, n in enumerate(self.span_names) if n in set(names)]
        nm = np.frombuffer(self.span_name, dtype=np.int32) if len(self.span_name) else np.zeros(0, np.int32)
        m = np.isin(nm, idx)
        conv = lambda a, dt: (np.frombuffer(a, dtype=dt) if len(a) else np.zeros(0, dt))[m]
        return nm[m], conv(self.span_ts, np.float64), conv(self.span_dur, np.float64), \
            conv(self.span_jid, np.int64), conv(self.span_real, np.float64)


_HDR = re.compile(r'"name":\s*"([^"]*)",\s*"cat":\s*"([^"]*)",\s*"pid":\s*(-?\d+),\s*"tid":\s*(-?\d+),'
                  r'\s*"ts":\s*(-?\d+),\s*"dur":\s*(-?\d+),\s*"ph":\s*"X"')
_JOBID = re.compile(r'"jobid":\s*"(-?\d+)"')
_REALNS = re.compile(r'"real_ns":\s*"(-?\d+)"')
_JOB_ID = re.compile(r'"job_id":\s*"([^"]*)"')
_TIDX = re.compile(r'"trace_idx":\s*(-?\d+)')
_SRC = re.compile(r'"source_file":\s*"([^"]*)"')


def _lines(path):
    """Decompress with an external gzip when available (much faster than the gzip module)."""
    p = str(path)
    if p.endswith(".gz"):
        import shutil
        import subprocess
        gz = shutil.which("gzip")
        if gz:
            proc = subprocess.Popen([gz, "-dc", p], stdout=subprocess.PIPE, bufsize=1 << 20)
            try:
                for b in proc.stdout:
                    yield b.decode("utf-8", "replace")
            finally:
                proc.stdout.close()
                proc.wait()
            return
        with gzip.open(p, "rt", encoding="utf-8", errors="replace") as fh:
            yield from fh
    else:
        with open(p, encoding="utf-8", errors="replace") as fh:
            yield from fh


def load_dft(paths, span_names, backward_tol_s):
    d = DFT()
    d.paths = [str(p) for p in paths]
    keep = set(span_names) | {"handle_match_success", "cancel_request_cb"}
    name_idx = {}
    metric = {"NS": 1e-9, "US": 1e-6, "MS": 1e-3}
    scale = None
    last_end = {}
    nan = float("nan")
    for path in paths:
        for line in _lines(path):
            if '"ph": "M"' in line or '"ph":"M"' in line:
                if '"time_metric"' in line:
                    try:
                        ev = json.loads(line.strip().rstrip(","))
                        v = str((ev.get("args") or {}).get("value", "")).upper()
                        if v in metric:
                            d.scales.add(v)
                    except ValueError:
                        pass
                continue
            m = _HDR.search(line)
            if m is None:
                # tolerate other key orders: slow path
                s = line.strip().rstrip(",")
                if not s or s in ("[", "]") or '"ph"' not in s:
                    continue
                try:
                    ev = json.loads(s)
                except ValueError:
                    continue
                if not isinstance(ev, dict) or ev.get("ph") != "X":
                    continue
                name, cat, pid, tid = ev.get("name"), ev.get("cat"), ev.get("pid"), ev.get("tid")
                raw_ts, raw_dur = float(ev.get("ts", 0)), float(ev.get("dur", 0) or 0)
            else:
                name, cat, pid, tid, raw_ts, raw_dur = m.group(1), m.group(2), m.group(3), m.group(4), \
                    float(m.group(5)), float(m.group(6))
            d.n_events += 1
            if scale is None:
                if len(d.scales) == 1:
                    scale = metric[next(iter(d.scales))]
                sc = scale if scale is not None else (1e-9 if raw_ts > 1e17 else (1e-6 if raw_ts > 1e14 else 1e-9))
            else:
                sc = scale
            ts, dur = raw_ts * sc, raw_dur * sc
            if cat == "simulation":
                d.has_flux_fiction = True
                if name == "faketime_advance":
                    ev = json.loads(line.strip().rstrip(","))
                    d.advances.append((ts, dur, fnum((ev.get("args") or {}).get("target_sim_time_s"))))
                elif name == "job_complete":
                    mm = _JOB_ID.search(line)
                    j = jobid_int(mm.group(1)) if mm else None
                    if j is not None and j not in d.complete_dur:
                        d.complete_dur[j] = dur
                elif name == "job_submit":
                    mm = _TIDX.search(line)
                    if mm and int(mm.group(1)) >= 0 and int(mm.group(1)) not in d.submit_ts:
                        d.submit_ts[int(mm.group(1))] = ts
                continue
            if cat != "CPP_APP":
                continue
            d.has_fluxion = True
            end = ts + dur
            if name != "mod_start":
                key = (path, pid, tid)
                prev = last_end.get(key)
                if prev is not None and end < prev[0] - backward_tol_s:
                    ms = _SRC.search(line)
                    d.thread_backward.append((ms.group(1) if ms else str(path), pid, tid, name, end, prev[0], prev[1]))
                if prev is None or end > prev[0]:
                    last_end[key] = (end, name)
            if name not in keep:
                continue
            mj = _JOBID.search(line)
            jid = int(mj.group(1)) if mj else -1
            if jid >= 2 ** 63 or jid < 0:
                jid = -1
            mr = _REALNS.search(line)
            real = int(mr.group(1)) * 1e-9 if mr and int(mr.group(1)) >= 0 else nan
            if name not in name_idx:
                name_idx[name] = len(d.span_names)
                d.span_names.append(name)
            d.span_name.append(name_idx[name])
            d.span_ts.append(ts)
            d.span_dur.append(dur)
            d.span_jid.append(jid)
            d.span_real.append(real)
            if name == "handle_match_success":
                args = (json.loads(line.strip().rstrip(",")).get("args") or {})
                status = str(args.get("match_status", ""))
                if status == "ALLOCATED" and jid >= 0 and jid not in d.match_alloc:
                    d.match_alloc[jid] = (ts, end)
                if status == "RESERVED" or str(args.get("reserved", "")) == "true":
                    d.reserved_events += 1
                    at = None
                    for k in ("at", "reserved_at", "t_estimate", "rsv_at"):
                        if k in args:
                            at = fnum(args[k])
                            break
                    if at is not None and jid >= 0:
                        d.reservations.append((jid, ts, at))
            elif name == "cancel_request_cb":
                d.cancel_ts.append(ts)
    if len(d.scales) > 1:
        d.scales.add("MIXED: first time_metric used for all events")
    return d


class Run:
    def __init__(self, run_dir, trace=None, nnodes=None):
        self.run_dir = Path(run_dir).resolve()
        self.inputs = {}
        self.notes = []
        rd = self.run_dir
        if (rd / "child" / "status.json").is_file() or (rd / "child" / "output").is_dir():
            self.child = rd / "child"
        else:
            self.child = rd
        c = self.child
        new_jobs = first_existing(rd / "jobs.csv", rd / "output" / "jobs.csv")
        self.layout = "new" if new_jobs else "old"

        # config
        cfg_path = first_existing(rd / "config.toml", c / "launch_config.toml", rd / "launch_config.toml")
        raw = load_toml(cfg_path) if cfg_path else None
        self.config = {}
        if raw:
            self.config.update({k: v for k, v in raw.items() if not isinstance(v, dict)})
            self.config.update(raw.get("flux_fiction", {}) or {})
        self.inputs["config"] = str(cfg_path) if cfg_path else None

        def j(name, *cands):
            p = first_existing(*cands)
            self.inputs[name] = str(p) if p else None
            return load_json(p) if p else None

        self.status = j("status", c / "status.json", rd / "status.json")
        self.summary = j("summary", c / "summary.json", rd / "summary.json")
        self.wall_time = j("wall_time", rd / "wall_time.json", c / "wall_time.json")
        self.provenance = j("provenance", rd / "provenance.json", c / "provenance.json")

        # task.json beside the (possibly deleted) generated trace (old layout)
        self.task = None
        jt = self.config.get("job_traces")
        if jt:
            self.task = j("task", Path(jt).parent / "task.json")

        # flux-fiction per-job records + Flux eventlog
        self.jobs = None      # jobid(str) -> dict
        self.flux = None      # jobid(str) -> dict of eventlog times
        if new_jobs:
            self._load_jobs_csv(new_jobs)
        tr = first_existing(c / "output" / "job_transitions.csv", rd / "output" / "job_transitions.csv")
        if self.jobs is None and tr:
            self._load_jobs_csv(tr)
        ev = first_existing(c / "output" / "eventlog.csv", rd / "output" / "eventlog.csv", rd / "eventlog.csv")
        if ev:
            self.inputs["flux_eventlog"] = str(ev)
            flux = {}
            with open(ev, newline="") as fh:
                for row in csv.DictReader(fh):
                    flux[row["jobid"]] = {k: fnum(v) for k, v in row.items() if k != "jobid"}
            # merge into any alloc/free already taken from jobs.csv
            if self.flux:
                for k, v in flux.items():
                    self.flux.setdefault(k, {}).update({a: b for a, b in v.items() if b is not None})
            else:
                self.flux = flux
        else:
            self.inputs.setdefault("flux_eventlog", None)

        # input trace
        self.trace = None
        tp = None
        if trace:
            tp = first_existing(trace)
            if tp is None:
                self.notes.append("--trace %s not found" % trace)
        if tp is None:
            tp = first_existing(rd / "input.csv", jt if jt else None)
        self.inputs["trace"] = str(tp) if tp else None
        if tp:
            self.trace = read_trace(tp)
        elif jt:
            self.notes.append("input trace %s not present (deleted after run?)" % jt)

        # DFTracer
        self.dft_paths = self._find_dft()
        self.inputs["dftracer"] = [str(p) for p in self.dft_paths] or None
        self._dft = None
        self._nnodes_override = nnodes

    # ---- loaders
    def _load_jobs_csv(self, path):
        self.inputs["jobs"] = str(path)
        jobs, flux = {}, {}
        with open(path, newline="") as fh:
            for row in csv.DictReader(fh):
                jid = _pick(row, "jobid")
                if jid is None:
                    continue
                nl = _pick(row, "nodelist")
                nodes = expand_hostlist(nl) if nl is not None else None
                nn = _pick(row, "nnodes")
                rec = {
                    "jobid": jid,
                    "trace_idx": int(float(_pick(row, "trace_idx"))) if _pick(row, "trace_idx") is not None else None,
                    "nnodes": int(float(nn)) if nn is not None else (len(nodes) if nodes else None),
                    "submit": fnum(_pick(row, "submit")),
                    "start": fnum(_pick(row, "start")),
                    "finish": fnum(_pick(row, "finish")),
                    "flux_observed_start": fnum(_pick(row, "flux_observed_start")),
                    "nodes": nodes,
                    "real_alloc": fnum(_pick(row, "real_alloc")),
                    "reserved_at": fnum(_pick(row, "reserved_at")),
                }
                jobs[jid] = rec
                a, f = fnum(_pick(row, "alloc")), fnum(_pick(row, "free"))
                if a is not None or f is not None:
                    flux[jid] = {"alloc": a, "free": f}
        self.jobs = jobs
        if flux:
            self.flux = flux
            self.inputs["flux_eventlog"] = str(path) + " (alloc/free columns)"

    def _find_dft(self):
        rd, c = self.run_dir, self.child
        cands = []
        if self.summary and self.summary.get("dftracer_merged_trace"):
            cands.append(Path(self.summary["dftracer_merged_trace"]))
        if self.status and self.status.get("dftracer_merged_trace"):
            cands.append(Path(self.status["dftracer_merged_trace"]))
        cands += [rd / "dftracer" / "unified-trace.pfw.gz", c / "dftracer" / "unified-trace.pfw.gz"]
        p = first_existing(*cands)
        if p:
            return [p]
        for d in (rd / "dftracer", c / "dftracer"):
            if d.is_dir() and not is_locked(d):
                files = sorted(Path(x) for x in glob.glob(str(d / "*.pfw*")))
                if files:
                    return files
        return []

    def dft(self, cfg):
        if self._dft is None and self.dft_paths:
            self._dft = load_dft(self.dft_paths, cfg["c5"]["fluxion_span_names"], cfg["c11"]["backward_tol_s"])
        return self._dft

    # ---- derived
    def trace_count(self):
        if self.trace is not None:
            return len(self.trace), "input trace rows (%s)" % self.inputs["trace"]
        if self.task and self.task.get("trace_rows") is not None:
            return int(self.task["trace_rows"]), "task.json trace_rows (%s)" % self.inputs["task"]
        for name, d in (("status.json", self.status), ("summary.json", self.summary)):
            if d and d.get("jobs_total") is not None:
                return int(d["jobs_total"]), "%s jobs_total (emulator's count of trace rows)" % name
        return None, None

    def graph_nodes(self):
        if self._nnodes_override:
            return int(self._nnodes_override), "--nnodes"
        if self.config.get("nnodes"):
            return int(self.config["nnodes"]), "run config nnodes (%s)" % self.inputs["config"]
        try:
            cap = self.summary["resource_summary"]["resources"]["node"]["capacity"]
            return int(cap), "summary.json resource_summary.resources.node.capacity (graph %s)" % (
                self.config.get("resource_R") or "?")
        except (TypeError, KeyError):
            pass
        rr = self.config.get("resource_R")
        if rr and first_existing(rr):
            n = count_jgf_nodes(rr)
            if n:
                return n, "node vertices in resource_R %s" % rr
        return None, None

    def policy(self):
        try:
            return self.summary["scheduler_metrics"]["qmanager_params"]["params"]["queue-policy"]
        except (TypeError, KeyError):
            pass
        for k in ("queue_policy", "policy"):
            if self.config.get(k):
                return self.config[k]
        if self.task and self.task.get("queue_policy"):
            return self.task["queue_policy"]
        return None


def count_jgf_nodes(path):
    d = load_json(path)
    try:
        nodes = d["graph"]["nodes"]
    except (TypeError, KeyError):
        return None
    return sum(1 for n in nodes if (n.get("metadata") or {}).get("type") == "node") or None


def read_trace(path):
    """Rows of a flux-fiction (sacct-style) trace in file order: trace_idx = row order."""
    with open(path) as fh:
        lines = [l for l in fh if not l.startswith("#")]
    delim = "|" if lines and "|" in lines[0] else ","
    out = []
    for row in csv.DictReader(lines, delimiter=delim, skipinitialspace=True):
        sub = fnum(row.get("t_submit"))
        if sub is None and row.get("Submit"):
            for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S"):
                try:
                    dt = _dt.datetime.strptime(row["Submit"], fmt)
                    sub = (dt - _dt.datetime(1970, 1, 1)).total_seconds()  # as flux-fiction datetime_to_epoch
                    break
                except ValueError:
                    pass
        el = fnum(row.get("elapsed_s"))
        if el is None and row.get("Elapsed"):
            el = walltime_s(row["Elapsed"])
        out.append({"submit": sub, "runtime": el})
    return out


def walltime_s(s):
    m = re.match(r"^\s*(\d+)[:-](\d+):(\d+):(\d+(?:\.\d+)?)\s*$", s)
    if m:
        d, h, mi, se = m.groups()
        return int(d) * 86400 + int(h) * 3600 + int(mi) * 60 + float(se)
    m = re.match(r"^\s*(\d+):(\d+):(\d+(?:\.\d+)?)\s*$", s)
    if m:
        h, mi, se = m.groups()
        return int(h) * 3600 + int(mi) * 60 + float(se)
    return fnum(s)


# --------------------------------------------------------------------------
# result helpers
# --------------------------------------------------------------------------
def result(status, measured=None, threshold=None, offenders=None, reason=None, cap=20, **extra):
    r = {"status": status, "measured": measured, "threshold": threshold}
    if offenders is not None:
        offenders = list(dict.fromkeys(offenders))
        r["offending_count"] = len(offenders)
        r["offending_job_ids"] = offenders[:cap]
    if reason:
        r["reason"] = reason
    r.update(extra)
    return r


def combine(subs, cap, measured=None, threshold=None, **extra):
    """Criterion status from sub-checks: any fail -> fail; else any required NE -> NE; else pass.

    A sub-check marked supplementary (a second method for the same property)
    can fail the criterion but does not make it not_evaluable when it lacks inputs.
    """
    sts = [s["status"] for s in subs.values() if s["status"] != NE or not s.get("supplementary")]
    if FAIL in sts:
        st = FAIL
    elif NE in sts or not sts:
        st = NE
    else:
        st = PASS
    offenders = []
    for s in subs.values():
        if s["status"] == FAIL:
            offenders += s.get("_all_offenders", s.get("offending_job_ids", []))
    for s in subs.values():
        s.pop("_all_offenders", None)
    reason = None
    if st == NE:
        reason = "; ".join("%s: %s" % (k, s.get("reason", "not evaluable")) for k, s in subs.items()
                           if s["status"] == NE and not s.get("supplementary"))
        if not sts:
            reason = "no sub-check could be evaluated"
    return result(st, measured, threshold, offenders if st == FAIL else [], reason, cap, subchecks=subs, **extra)


def sub(status, measured=None, threshold=None, offenders=None, reason=None, cap=20, supplementary=False, **extra):
    r = result(status, measured, threshold, offenders, reason, cap, **extra)
    if supplementary:
        r["supplementary"] = True
    if offenders is not None:
        r["_all_offenders"] = list(dict.fromkeys(offenders))
    return r


def rnd(x, n=6):
    return None if x is None else round(float(x), n)


# --------------------------------------------------------------------------
# criteria
# --------------------------------------------------------------------------
def c1(run, cfg, cap):
    t = cfg["c1"]
    subs = {}
    # exit status / state
    st = None
    for name, d in (("status.json", run.status), ("wall_time.json", run.wall_time), ("summary.json", run.summary)):
        if d and ("return_code" in d or "state" in d or "exit_code" in d or "rc" in d):
            st = (name, d)
            break
    if st is None:
        subs["exit"] = sub(NE, reason="no status.json / wall_time.json / summary.json with state or return_code")
    else:
        name, d = st
        rc = d.get("return_code", d.get("exit_code", d.get("rc")))
        state = d.get("state")
        bad = []
        if rc is None:
            subs["exit"] = sub(NE, {"state": state}, reason="%s has no return_code" % name)
        else:
            if int(rc) not in t["ok_return_codes"]:
                bad.append("return_code=%s" % rc)
            if state is not None and state not in t["ok_states"]:
                bad.append("state=%s" % state)
            done, total = d.get("jobs_completed"), d.get("jobs_total")
            if done is not None and total is not None and done != total:
                bad.append("jobs_completed %s != jobs_total %s" % (done, total))
            subs["exit"] = sub(FAIL if bad else PASS,
                               {"source": name, "state": state, "return_code": rc,
                                "jobs_completed": d.get("jobs_completed"), "jobs_total": d.get("jobs_total")},
                               {"ok_states": t["ok_states"], "ok_return_codes": t["ok_return_codes"]},
                               reason="; ".join(bad) or None)
    n, nsrc = run.trace_count()
    if run.jobs is None:
        subs["ff_records"] = sub(NE, reason="no jobs.csv / job_transitions.csv")
    elif n is None:
        subs["ff_records"] = sub(NE, reason="trace job count unknown (no trace, task.json or jobs_total)")
    else:
        complete = {k for k, j in run.jobs.items() if None not in (j["submit"], j["start"], j["finish"])}
        missing = [k for k in run.jobs if k not in complete]
        idx = {j["trace_idx"] for j in run.jobs.values() if j["trace_idx"] is not None}
        missing_idx = ["trace_idx:%d" % i for i in range(n) if i not in idx] if idx else []
        miss = missing + missing_idx
        ok = len(complete) == n and not miss
        subs["ff_records"] = sub(PASS if ok else FAIL,
                                 {"trace_jobs": n, "trace_count_source": nsrc, "ff_jobs": len(run.jobs),
                                  "ff_complete": len(complete), "missing": max(len(miss), n - len(complete))},
                                 {"ff_complete": n, "missing": 0}, miss)
    if t.get("require_flux_eventlog", True):
        if run.flux is None:
            subs["flux_eventlog"] = sub(NE, reason="no Flux eventlog (eventlog.csv / jobs.csv alloc)")
        elif n is None:
            subs["flux_eventlog"] = sub(NE, reason="trace job count unknown")
        else:
            need = [k for k in ("alloc", "start", "finish", "free") if any(v.get(k) is not None for v in run.flux.values())]
            if "alloc" not in need:
                subs["flux_eventlog"] = sub(NE, reason="Flux records carry no alloc times")
            else:
                inc = [jid for jid, v in run.flux.items() if any(v.get(k) is None for k in need)]
                notin = [jid for jid in (run.jobs or {}) if jid not in run.flux]
                ok = len(run.flux) == n and not inc and not notin
                subs["flux_eventlog"] = sub(PASS if ok else FAIL,
                                            {"flux_jobs": len(run.flux), "events_required": need,
                                             "incomplete": len(inc), "ff_jobs_missing_in_flux": len(notin)},
                                            {"flux_jobs": n, "incomplete": 0}, inc + notin)
    return combine(subs, cap)


def c2(run, cfg, cap, expect=None):
    t = cfg["c2"]
    if run.provenance is None:
        hint = []
        for k in ("fluxion_variant", "start_time_source", "resource_R"):
            if k in run.config:
                hint.append("%s=%s" % (k, run.config[k]))
        return result(NE, reason="no provenance.json in run dir (older layout; launch config only records %s)"
                      % (", ".join(hint) or "nothing relevant"), cap=cap)
    flat = flatten(run.provenance)
    missing = [k for k in t["required_keys"] if not flat.get(k) and not run.provenance.get(k)]
    mism = []
    if expect is not None:
        for k, v in flatten(expect).items():
            if str(flat.get(k)) != str(v):
                mism.append({"key": k, "expected": v, "recorded": flat.get(k)})
    st = FAIL if (missing or mism) else PASS
    reason = None
    if expect is None and st == PASS:
        reason = "required keys present; no --expect given, values not compared"
    return result(st, {"missing_keys": missing, "mismatches": mism, "compared_to_expect": expect is not None},
                  {"required_keys": t["required_keys"]}, None, reason, cap,
                  trace_dir=flat.get("trace_dir") or flat.get("dftracer_unified_trace"))


def flatten(d, pre=""):
    out = {}
    for k, v in (d or {}).items():
        key = pre + str(k)
        if isinstance(v, dict):
            out.update(flatten(v, key + "."))
        else:
            out[key] = v
    return out


def _pairs(run, a_get, b_get):
    out = []
    for jid, j in (run.jobs or {}).items():
        a, b = a_get(jid, j), b_get(jid, j)
        if a is not None and b is not None:
            out.append((jid, a, b))
    return out


def _flux(run, jid, key):
    return (run.flux or {}).get(jid, {}).get(key)


LAG_AGNOSTIC_SKIP = ("start_time_source = lag_agnostic: STARTED is deliberately not Flux's "
                     "clock (as if the scheduler were infinitely fast), so agreement with it is not a criterion")


def _lag_agnostic(run):
    return run.config.get("start_time_source") == "lag_agnostic"


def c3(run, cfg, cap):
    thr = cfg["c3"]["max_abs_start_minus_alloc_s"]
    if _lag_agnostic(run):
        return result(NE, reason=LAG_AGNOSTIC_SKIP, cap=cap)
    if run.jobs is None:
        return result(NE, reason="no flux-fiction job records", cap=cap)
    if run.flux is None:
        return result(NE, reason="no Flux alloc times (eventlog.csv / jobs.csv alloc)", cap=cap)
    p = _pairs(run, lambda jid, j: j["start"], lambda jid, j: _flux(run, jid, "alloc"))
    if not p:
        return result(NE, reason="no job has both START and Flux alloc", cap=cap)
    d = [(jid, abs(a - b), a - b) for jid, a, b in p]
    worst = max(d, key=lambda x: x[1])
    off = [jid for jid, ad, _ in sorted(d, key=lambda x: -x[1]) if ad > thr]
    return result(PASS if not off else FAIL,
                  {"max_abs_start_minus_alloc_s": rnd(worst[1]), "worst_job": worst[0],
                   "max_start_minus_alloc_s": rnd(max(x[2] for x in d)),
                   "min_start_minus_alloc_s": rnd(min(x[2] for x in d)),
                   "jobs_compared": len(d), "jobs_started": sum(1 for j in run.jobs.values() if j["start"] is not None),
                   "start_time_source": run.config.get("start_time_source")},
                  {"max_abs_start_minus_alloc_s": thr}, off, cap=cap)


def discordant(ids, a, b, tol, max_pairwise):
    """Pairs ordered one way by a and the other by b, each by more than tol."""
    n = len(ids)
    if n < 2:
        return 0, [], "pairwise"
    a = np.asarray(a, float)
    b = np.asarray(b, float)
    order = np.argsort(a, kind="stable")
    a, b = a[order], b[order]
    ids = [ids[i] for i in order]
    per = np.zeros(n, dtype=np.int64)
    if n > max_pairwise:
        m = ((a[1:] - a[:-1]) > tol) & ((b[:-1] - b[1:]) > tol)
        per[:-1] += m
        per[1:] += m
        count, method = int(m.sum()), "adjacent pairs only (n > max_pairwise_jobs)"
    else:
        count, ch = 0, max(1, 2_000_000 // n)
        for s in range(0, n, ch):
            e = min(n, s + ch)
            m = ((a[None, :] - a[s:e, None]) > tol) & ((b[s:e, None] - b[None, :]) > tol)
            count += int(m.sum())
            per[s:e] += m.sum(1)
            per += m.sum(0)
        method = "pairwise"
    off = [ids[i] for i in np.argsort(-per, kind="stable") if per[i] > 0]
    return count, off, method


def _agree(pairs, gap_thr, tol, max_pw, cap, what):
    if not pairs:
        return sub(NE, reason="no jobs with both %s" % what)
    ids = [p[0] for p in pairs]
    a = [p[1] for p in pairs]
    b = [p[2] for p in pairs]
    gaps = [abs(x - y) for x, y in zip(a, b)]
    nd, doff, method = discordant(ids, a, b, tol, max_pw)
    goff = [ids[i] for i in sorted(range(len(ids)), key=lambda i: -gaps[i]) if gaps[i] >= gap_thr]
    ok = nd == 0 and not goff
    return sub(PASS if ok else FAIL,
               {"jobs": len(ids), "order_disagreements": nd, "order_method": method,
                "max_gap_s": rnd(max(gaps)), "jobs_gap_ge_threshold": len(goff)},
               None, doff + goff, cap=cap)


def c4(run, cfg, cap):
    t = cfg["c4"]
    thr = {"max_gap_s": t["max_gap_s"], "max_order_disagreements": t["max_order_disagreements"],
           "order_tie_tol_s": t["order_tie_tol_s"]}
    mp = cfg["general"]["max_pairwise_jobs"]
    if run.jobs is None or run.flux is None:
        return result(NE, reason="needs flux-fiction records and Flux eventlog", threshold=thr, cap=cap)
    subs = {}
    if _lag_agnostic(run):
        subs["alloc_ff_vs_flux"] = sub(NE, reason=LAG_AGNOSTIC_SKIP, supplementary=True)
    else:
        subs["alloc_ff_vs_flux"] = _agree(
            _pairs(run, lambda i, j: j["start"], lambda i, j: _flux(run, i, "alloc")),
            t["max_gap_s"], t["order_tie_tol_s"], mp, cap, "START and Flux alloc")
    if _lag_agnostic(run):
        # FINISH = STARTED + runtime, so it is off Flux's clock for the same reason.
        subs["free_ff_vs_flux"] = sub(NE, reason=LAG_AGNOSTIC_SKIP, supplementary=True)
    elif any(v.get("free") is not None for v in run.flux.values()):
        subs["free_ff_vs_flux"] = _agree(_pairs(run, lambda i, j: j["finish"], lambda i, j: _flux(run, i, "free")),
                                         t["max_gap_s"], t["order_tie_tol_s"], mp, cap, "FINISH and Flux free")
    else:
        subs["free_ff_vs_flux"] = sub(NE, reason="no Flux free times")
    d = run.dft(cfg)
    if d is None or not d.has_fluxion:
        subs["alloc_flux_vs_dftracer"] = sub(NE, reason="no Fluxion DFTracer spans")
        subs["free_flux_vs_dftracer"] = sub(NE, reason="no Fluxion DFTracer spans")
    else:
        if not d.match_alloc:
            subs["alloc_flux_vs_dftracer"] = sub(NE, reason="no handle_match_success ALLOCATED spans with jobid")
        else:
            subs["alloc_flux_vs_dftracer"] = _agree(
                _pairs(run, lambda i, j: _flux(run, i, "alloc"),
                       lambda i, j: (d.match_alloc.get(jobid_int(i)) or (None, None))[1]),
                t["max_gap_s"], t["order_tie_tol_s"], mp, cap,
                "Flux alloc and Fluxion handle_match_success end")
        frees = sorted(v["free"] for v in run.flux.values() if v.get("free") is not None)
        canc = sorted(d.cancel_ts)
        if not canc:
            subs["free_flux_vs_dftracer"] = sub(NE, reason="no cancel_request_cb spans", supplementary=True)
        elif len(canc) != len(frees):
            subs["free_flux_vs_dftracer"] = sub(
                NE, {"flux_frees": len(frees), "fluxion_cancels": len(canc)},
                reason="cancel_request_cb carries no jobid and also cancels reservations "
                       "(%d spans vs %d frees), so frees cannot be isolated" % (len(canc), len(frees)),
                supplementary=True)
        else:
            gaps = [abs(x - y) for x, y in zip(frees, canc)]
            n_bad = sum(g >= t["max_gap_s"] for g in gaps)
            subs["free_flux_vs_dftracer"] = sub(
                PASS if n_bad == 0 else FAIL,
                {"frees": len(frees), "max_gap_s": rnd(max(gaps)), "gaps_ge_threshold": n_bad,
                 "method": "rank-wise: k-th Flux free vs k-th cancel_request_cb (spans carry no jobid, so order per job is not checkable)"},
                supplementary=True)
    return combine(subs, cap, threshold=thr)


def _match_ends(d):
    """jobid_int -> sorted end times of Fluxion run_match spans carrying that jobid."""
    _, ts, dur, jid, _ = d.spans(["run_match"])
    out = defaultdict(list)
    for a, b, j in zip(ts, dur, jid):
        if j >= 0:
            out[int(j)].append(float(a + b))
    for v in out.values():
        v.sort()
    return out


def _decision_end(ends, alloc, eps):
    """End of the last run_match for a job that finished by Flux's alloc (the allocating match)."""
    if not ends or alloc is None:
        return None
    k = bisect.bisect_right(ends, alloc + eps)
    return ends[k - 1] if k else None


def c5(run, cfg, cap):
    t = cfg["c5"]
    thr = {"max_jumps_in_open_spans": t["max_jumps_in_open_spans"], "min_jump_s": t["min_jump_s"],
           "span_excess_tol_s": t["span_excess_tol_s"]}
    d = run.dft(cfg)
    if d is None:
        return result(NE, reason="no DFTracer trace", threshold=thr, cap=cap)
    subs = {}
    eps = t["containment_eps_s"]
    jumps = sorted((ts, ts + dur) for ts, dur, _ in d.advances if dur >= t["min_jump_s"])
    sp_name, sp_ts, sp_dur, sp_jid, _ = d.spans(t["fluxion_span_names"])
    if not d.advances:
        reason = "no faketime_advance events (flux-fiction not traced or no faketime)"
        subs["jumps_in_fluxion_spans"] = sub(NE, reason=reason)
        subs["jumps_in_flux_rpc_windows"] = sub(NE, reason=reason)
        subs["jumps_in_match_to_alloc"] = sub(NE, reason=reason, supplementary=True)
    else:
        j0 = [x[0] for x in jumps]
        if not len(sp_ts):
            subs["jumps_in_fluxion_spans"] = sub(NE, reason="no Fluxion spans in trace")
        else:
            # The faked clock is monotonic, so jumps are disjoint and sorted by
            # both ends: the jumps inside [ts, end] are a contiguous index range.
            ja = np.asarray([x[0] for x in jumps], float)
            jb = np.asarray([x[1] for x in jumps], float)
            lo = np.searchsorted(ja, sp_ts - eps, side="left")
            hi = np.searchsorted(jb, sp_ts + sp_dur + eps, side="right")
            n_in = np.maximum(0, hi - lo)
            hits, off = [], []
            for i in np.nonzero(n_in)[0]:
                k = int(lo[i])
                jid = int(sp_jid[i]) if sp_jid[i] >= 0 else None
                name = d.span_names[sp_name[i]]
                hits.append({"span": name, "span_ts": rnd(sp_ts[i]), "span_dur_s": rnd(sp_dur[i]),
                             "jump_from": rnd(ja[k]), "jump_s": rnd(jb[k] - ja[k]), "jumps": int(n_in[i]),
                             "jobid": jid})
                off.append(str(jid) if jid is not None else "%s@%.6f" % (name, sp_ts[i]))
            n_hits = int(n_in.sum())
            subs["jumps_in_fluxion_spans"] = sub(
                PASS if n_hits <= t["max_jumps_in_open_spans"] else FAIL,
                {"jumps": len(jumps), "spans_checked": int(len(sp_ts)), "jumps_inside_spans": n_hits,
                 "spans_with_jump": len(hits), "examples": hits[:cap]}, None, off, cap=cap)
        if run.flux is None:
            subs["jumps_in_flux_rpc_windows"] = sub(NE, reason="no Flux eventlog")
        else:
            wins = [tuple(w) for w in t["flux_eventlog_windows"]]
            # Without Flux's own exec 'start' (new jobs.csv layout) the window
            # alloc->start ends at flux-fiction's START, i.e. when Sim Exec
            # registered the job, which is the end of quiescence Gate 3.
            recs, start_src = {}, "Flux eventlog start"
            no_flux_start = not any(v.get("start") is not None for v in run.flux.values())
            for jid, v in run.flux.items():
                r = dict(v)
                if no_flux_start and run.jobs and jid in run.jobs:
                    r["start"] = run.jobs[jid]["start"]
                    start_src = "flux-fiction START (no Flux exec start recorded)"
                recs[jid] = r
            usable = [w for w in wins if any(v.get(w[0]) is not None and v.get(w[1]) is not None for v in recs.values())]
            skipped = ["%s->%s" % w for w in wins if w not in usable]
            if not usable:
                subs["jumps_in_flux_rpc_windows"] = sub(NE, reason="Flux records lack the window events %s" % wins)
            else:
                cnt = defaultdict(int)
                off, ex = [], []
                for jid, v in recs.items():
                    for w in usable:
                        a0, a1 = v.get(w[0]), v.get(w[1])
                        if a0 is None or a1 is None:
                            continue
                        lo = bisect.bisect_left(j0, a0 - eps)
                        for k in range(lo, len(jumps)):
                            a, b = jumps[k]
                            if a > a1 + eps:
                                break
                            if b <= a1 + eps:
                                cnt["%s->%s" % w] += 1
                                off.append(jid)
                                ex.append({"jobid": jid, "window": "%s->%s" % w, "window_s": rnd(a1 - a0),
                                           "jump_from": rnd(a), "jump_s": rnd(b - a)})
                n = sum(cnt.values())
                subs["jumps_in_flux_rpc_windows"] = sub(
                    PASS if n <= t["max_jumps_in_open_spans"] else FAIL,
                    {"windows": ["%s->%s" % w for w in usable], "windows_skipped_no_data": skipped,
                     "window_start_source": start_src, "jumps_inside_windows": dict(cnt), "examples": ex[:cap]},
                    None, off, cap=cap)
        # match->alloc: Fluxion decided (end of the job's allocating run_match)
        # but Flux has not yet posted alloc; the sched.alloc response is in
        # flight. A jump here means Flux records the allocation at a later
        # emulated time than Fluxion made it (quiescence Gate 3 not holding).
        # Supplementary: it fails C5 when it finds a jump, but traces whose
        # run_match spans carry no jobid leave C5 to the other sub-checks.
        mends = _match_ends(d)
        if run.flux is None:
            subs["jumps_in_match_to_alloc"] = sub(NE, reason="no Flux eventlog", supplementary=True)
        elif not mends:
            subs["jumps_in_match_to_alloc"] = sub(NE, reason="no Fluxion run_match spans with jobid", supplementary=True)
        else:
            n, off, ex, gaps = 0, [], [], []
            for jid, v in run.flux.items():
                a1 = v.get("alloc")
                a0 = _decision_end(mends.get(jobid_int(jid)), a1, eps)
                if a0 is None:
                    continue
                gaps.append((a1 - a0, jid))
                lo = bisect.bisect_left(j0, a0 - eps)
                for k in range(lo, len(jumps)):
                    a, b = jumps[k]
                    if a > a1 + eps:
                        break
                    if b <= a1 + eps:
                        n += 1
                        off.append(jid)
                        ex.append({"jobid": jid, "window_s": rnd(a1 - a0), "jump_from": rnd(a),
                                   "jump_s": rnd(b - a)})
            if not gaps:
                subs["jumps_in_match_to_alloc"] = sub(NE, reason="no job has both a run_match span and a Flux alloc",
                                                       supplementary=True)
            else:
                gaps.sort(reverse=True)
                subs["jumps_in_match_to_alloc"] = sub(
                    PASS if n <= t["max_jumps_in_open_spans"] else FAIL,
                    {"jobs": len(gaps), "jumps_inside_windows": n,
                     "max_window_s": rnd(gaps[0][0]), "max_window_jobid": gaps[0][1],
                     "window": "end of last run_match for the job at or before Flux alloc -> Flux alloc",
                     "examples": ex[:cap]},
                    None, off, cap=cap, supplementary=True)
    _, l_ts, l_dur, _, l_real = d.spans(["sched_loop_active"])
    ok = ~np.isnan(l_real)
    l_ts, l_dur, l_real = l_ts[ok], l_dur[ok], l_real[ok]
    if not len(l_ts):
        subs["sched_loop_faked_minus_real"] = sub(NE, reason="no sched_loop_active spans with real_ns", supplementary=True)
    else:
        ex = l_dur - l_real
        bad = np.nonzero(ex > t["span_excess_tol_s"])[0]
        subs["sched_loop_faked_minus_real"] = sub(
            PASS if len(bad) <= t["max_jumps_in_open_spans"] else FAIL,
            {"loops": int(len(l_ts)), "max_emulated_minus_real_s": rnd(ex.max(), 9),
             "loops_over_tol": int(len(bad)),
             "sum_emulated_s": rnd(l_dur.sum()), "sum_real_s": rnd(l_real.sum())},
            None, ["sched_loop_active@%.6f" % l_ts[i] for i in bad], cap=cap, supplementary=True)
    return combine(subs, cap, threshold=thr)


def _node_intervals(run, start_get, end_get):
    by = defaultdict(list)
    for jid, j in run.jobs.items():
        s, e = start_get(jid, j), end_get(jid, j)
        if s is None or e is None or not j["nodes"]:
            continue
        for n in j["nodes"]:
            by[n].append((s, e, jid))
    for L in by.values():
        L.sort()
    return by


def _have_nodes(run):
    return run.jobs is not None and any(j["nodes"] for j in run.jobs.values())


def _trigger_check(run, sub_get, start_get, end_get, tol, cap, label):
    """Violation if start < submit, or start < the latest end of an earlier job on any of its nodes."""
    by = _node_intervals(run, start_get, end_get)
    off, before_submit, before_free, worst = [], 0, 0, 0.0
    trig = {}
    for n, L in by.items():
        run_max = None
        for s, e, jid in L:
            if run_max is not None:
                trig[jid] = max(trig.get(jid, -1e300), run_max)
            run_max = e if run_max is None else max(run_max, e)
    for jid, j in run.jobs.items():
        s, sb = start_get(jid, j), sub_get(jid, j)
        if s is None:
            continue
        if sb is not None and s < sb - tol:
            before_submit += 1
            off.append(jid)
            worst = max(worst, sb - s)
        if jid in trig and s < trig[jid] - tol:
            before_free += 1
            off.append(jid)
            worst = max(worst, trig[jid] - s)
    return sub(PASS if not off else FAIL,
               {"clock": label, "starts_before_submit": before_submit,
                "starts_before_node_free": before_free, "max_early_s": rnd(worst)},
               None, off, cap=cap)


def c6(run, cfg, cap):
    t = cfg["c6"]
    thr = {"tol_s": t["tol_s"], "max_violations": t["max_violations"]}
    if run.jobs is None:
        return result(NE, reason="no flux-fiction job records", threshold=thr, cap=cap)
    subs = {}
    if _have_nodes(run):
        subs["ff"] = _trigger_check(run, lambda i, j: j["submit"], lambda i, j: j["start"],
                                    lambda i, j: j["finish"], t["tol_s"], cap, "flux-fiction SUBMIT/START/FINISH")
        if run.flux is not None and any(v.get("submit") is not None for v in run.flux.values()):
            subs["flux"] = _trigger_check(run, lambda i, j: _flux(run, i, "submit"), lambda i, j: _flux(run, i, "alloc"),
                                          lambda i, j: _flux(run, i, "free"), t["tol_s"], cap,
                                          "Flux eventlog submit/alloc/free")
    else:
        # Without node lists the triggering free cannot be identified; check submit only.
        r = _trigger_check(run, lambda i, j: j["submit"], lambda i, j: j["start"], lambda i, j: j["finish"],
                           t["tol_s"], cap, "flux-fiction SUBMIT/START")
        subs["ff_submit_only"] = r
        subs["ff_triggering_free"] = sub(NE, reason="no per-job node lists (NODELIST empty): triggering free unknown")
    return combine(subs, cap, threshold=thr)


def c7(run, cfg, cap):
    t = cfg["c7"]
    thr = {"max_abs_runtime_error_s": t["max_abs_runtime_error_s"], "sources": t["sources"]}
    if run.jobs is None:
        return result(NE, reason="no flux-fiction job records", threshold=thr, cap=cap)
    ref, refsrc = {}, None
    if run.trace is not None:
        for jid, j in run.jobs.items():
            ti = j["trace_idx"]
            if ti is not None and 0 <= ti < len(run.trace) and run.trace[ti]["runtime"] is not None:
                ref[jid] = run.trace[ti]["runtime"]
        refsrc = "input trace %s (elapsed_s / Elapsed by trace_idx)" % run.inputs["trace"]
    else:
        d = run.dft(cfg)
        if t["allow_dftracer_runtime_reference"] and d is not None and d.complete_dur:
            for jid in run.jobs:
                r = d.complete_dur.get(jobid_int(jid))
                if r is not None:
                    ref[jid] = r
            refsrc = ("DFTracer job_complete.dur (flux-fiction's parsed copy of the trace runtime; "
                      "input trace not available)")
    if not ref:
        return result(NE, reason="no prescribed runtime: input trace absent%s" % (
            "" if t["allow_dftracer_runtime_reference"] else " and DFTracer fallback disabled")
            + (" and no DFTracer job_complete events" if t["allow_dftracer_runtime_reference"] else ""),
            threshold=thr, cap=cap)
    subs = {}
    for src in t["sources"]:
        if src == "ff":
            get = lambda jid, j: (j["finish"] - j["start"]) if None not in (j["finish"], j["start"]) else None
        elif src == "flux_eventlog":
            if _lag_agnostic(run):
                subs[src] = sub(NE, reason=LAG_AGNOSTIC_SKIP, supplementary=True)
                continue
            if run.flux is None or not any(v.get("start") is not None and v.get("finish") is not None for v in run.flux.values()):
                subs[src] = sub(NE, reason="no Flux eventlog start/finish", supplementary=True)
                continue
            get = lambda jid, j: (_flux(run, jid, "finish") - _flux(run, jid, "start")) if None not in (
                _flux(run, jid, "finish"), _flux(run, jid, "start")) else None
        else:
            subs[src] = sub(NE, reason="unknown source")
            continue
        errs = []
        for jid, j in run.jobs.items():
            r = get(jid, j)
            if r is not None and jid in ref:
                errs.append((jid, r - ref[jid]))
        if not errs:
            subs[src] = sub(NE, reason="no job with both a runtime and a reference")
            continue
        off = [jid for jid, e in sorted(errs, key=lambda x: -abs(x[1])) if abs(e) > t["max_abs_runtime_error_s"]]
        subs[src] = sub(PASS if not off else FAIL,
                        {"jobs": len(errs), "max_abs_error_s": rnd(max(abs(e) for _, e in errs)),
                         "max_error_s": rnd(max(e for _, e in errs)), "min_error_s": rnd(min(e for _, e in errs)),
                         "jobs_over_tol": len(off)}, None, off, cap=cap)
    return combine(subs, cap, threshold=thr, reference=refsrc)


def c8(run, cfg, cap):
    t = cfg["c8"]
    thr = {"tol_s": t["tol_s"], "max_violations": t["max_violations"]}
    pol = run.policy()
    if run.jobs is None:
        return result(NE, reason="no flux-fiction job records", threshold=thr, cap=cap)
    obs = defaultdict(list)   # jobid(str) -> [(seen_at, reserved_start)]
    src = None
    by_int = {jobid_int(k): k for k in run.jobs}
    d = run.dft(cfg)
    if d is not None and d.reservations:
        for jid, ts, at in d.reservations:
            if jid in by_int:
                obs[by_int[jid]].append((ts, at))
        src = "DFTracer handle_match_success RESERVED spans with an 'at' arg"
    elif any(j["reserved_at"] is not None for j in run.jobs.values()):
        for jid, j in run.jobs.items():
            if j["reserved_at"] is not None:
                obs[jid].append((j["submit"], j["reserved_at"]))
        src = "jobs.csv reserved_at / t_estimate column"
    if not obs:
        why = []
        if d is None:
            why.append("no DFTracer trace")
        else:
            why.append("%d Fluxion RESERVED events, none carrying a reserved start time ('at'): this Fluxion "
                       "build tags handle_match_success with reserved=true/false only" % d.reserved_events)
        why.append("no reserved_at/t_estimate column in job records")
        return result(NE, {"queue_policy": pol}, thr, reason="; ".join(why), cap=cap)
    # A reserved job's start must not be later than its earliest reserved start
    # while a job submitted after it (i.e. behind it in the FCFS queue) started first.
    off, ex = [], []
    for jid, L in obs.items():
        j = run.jobs[jid]
        if j["start"] is None:
            continue
        first_seen = min(s for s, _ in L)
        best = min(a for _, a in L)
        delay = j["start"] - best
        if delay <= t["tol_s"]:
            continue
        bf = [k for k, o in run.jobs.items() if o["submit"] is not None and j["submit"] is not None
              and o["submit"] > j["submit"] and o["start"] is not None and first_seen <= o["start"] < j["start"]]
        if bf:
            off.append(jid)
            ex.append({"jobid": jid, "reserved_start": rnd(best), "start": rnd(j["start"]), "delay_s": rnd(delay),
                       "backfilled_meanwhile": bf[:5], "backfilled_count": len(bf)})
    return result(PASS if len(off) <= t["max_violations"] else FAIL,
                  {"queue_policy": pol, "reserved_jobs": len(obs), "violations": len(off), "examples": ex[:cap],
                   "note": "depth per policy is taken from which jobs Fluxion reserved, not re-derived"},
                  thr, off, cap=cap, reference=src)


def c9(run, cfg, cap):
    thr = cfg["c9"]["max_abs_diff_s"]
    if _lag_agnostic(run):
        return result(NE, reason=LAG_AGNOSTIC_SKIP, threshold={"max_abs_diff_s": thr}, cap=cap)
    if run.jobs is None:
        return result(NE, reason="no flux-fiction job records", cap=cap)
    d = run.dft(cfg)
    if d is None or not d.has_fluxion:
        return result(NE, reason="no Fluxion DFTracer spans", threshold={"max_abs_diff_s": thr}, cap=cap)
    diffs = []
    if d.match_alloc:
        src = "handle_match_success (ALLOCATED) start"
        for jid, j in run.jobs.items():
            m = d.match_alloc.get(jobid_int(jid))
            if m is not None and j["start"] is not None:
                diffs.append((jid, m[0] - j["start"]))
    else:
        # Not every policy path emits handle_match_success (FCFS does not);
        # the allocating run_match is the last one for the job that ended by
        # Flux's alloc.
        src = "end of the job's last run_match at or before Flux alloc (no handle_match_success spans)"
        mends = _match_ends(d)
        eps = cfg["c5"]["containment_eps_s"]
        for jid, j in run.jobs.items():
            m = _decision_end(mends.get(jobid_int(jid)), _flux(run, jid, "alloc"), eps)
            if m is not None and j["start"] is not None:
                diffs.append((jid, m - j["start"]))
    if not diffs:
        return result(NE, reason="no job matched between Fluxion decision spans and job records",
                      threshold={"max_abs_diff_s": thr}, cap=cap)
    off = [jid for jid, x in sorted(diffs, key=lambda x: -abs(x[1])) if abs(x) > thr]
    return result(PASS if not off else FAIL,
                  {"jobs": len(diffs), "max_abs_diff_s": rnd(max(abs(x) for _, x in diffs)),
                   "max_fluxion_minus_emulated_s": rnd(max(x for _, x in diffs)),
                   "min_fluxion_minus_emulated_s": rnd(min(x for _, x in diffs)),
                   "fluxion_time_source": src,
                   "method": "Fluxion's clock at its allocation decision vs emulated START; "
                             "reservation/walltime ends are computed from that clock"},
                  {"max_abs_diff_s": thr}, off, cap=cap)


def _overlaps(by, tol):
    pairs, worst = [], 0.0
    for n, L in by.items():
        max_end, holder = None, None
        for s, e, jid in L:
            if max_end is not None and max_end - s > tol:
                pairs.append((holder, jid, n))
                worst = max(worst, max_end - s)
            if max_end is None or e > max_end:
                max_end, holder = e, jid
    return pairs, worst


def c10(run, cfg, cap):
    t = cfg["c10"]
    thr = {"overlap_tol_s": t["overlap_tol_s"], "max_violations": t["max_violations"]}
    if run.jobs is None:
        return result(NE, reason="no flux-fiction job records", threshold=thr, cap=cap)
    if not _have_nodes(run):
        return result(NE, reason="no per-job node lists (NODELIST empty or absent)", threshold=thr, cap=cap)
    subs = {}
    for clk in t["clocks"]:
        if clk == "ff":
            by = _node_intervals(run, lambda i, j: j["start"], lambda i, j: j["finish"])
        elif clk == "flux_eventlog":
            if run.flux is None or not any(v.get("free") is not None for v in run.flux.values()):
                subs[clk] = sub(NE, reason="no Flux alloc/free", supplementary=True)
                continue
            by = _node_intervals(run, lambda i, j: _flux(run, i, "alloc"), lambda i, j: _flux(run, i, "free"))
        else:
            continue
        pairs, worst = _overlaps(by, t["overlap_tol_s"])
        off = []
        for a, b, _ in pairs:
            off += [a, b]
        subs[clk] = sub(PASS if len(pairs) <= t["max_violations"] else FAIL,
                        {"nodes_seen": len(by), "overlapping_pairs": len(pairs), "max_overlap_s": rnd(worst),
                         "examples": [{"node": n, "jobs": [a, b]} for a, b, n in pairs[:cap]]},
                        None, off, cap=cap)
    return combine(subs, cap, threshold=thr)


def c11(run, cfg, cap):
    t = cfg["c11"]
    tol = t["backward_tol_s"]
    thr = {"backward_tol_s": tol, "submit_match_tol_s": t["submit_match_tol_s"], "max_violations": t["max_violations"]}
    subs = {}
    d = run.dft(cfg)
    if d is None or not d.has_fluxion:
        subs["fluxion_thread_clock"] = sub(NE, reason="no Fluxion DFTracer spans")
    else:
        n = len(d.thread_backward)
        subs["fluxion_thread_clock"] = sub(
            PASS if n <= t["max_violations"] else FAIL,
            {"backward_steps": n, "max_step_back_s": rnd(max((p - e for *_, e, p, _n in d.thread_backward), default=0.0)),
             "method": "per (trace file, pid, tid): span end times in emission order must not decrease",
             "examples": [{"span": nm, "end": rnd(e), "prev_end": rnd(p), "prev_span": pn}
                          for _, _, _, nm, e, p, pn in d.thread_backward[:cap]]}, None,
            ["%s@%.6f" % (x[3], x[4]) for x in d.thread_backward], cap=cap)
    if d is None or not d.advances:
        subs["faketime_advances"] = sub(NE, reason="no faketime_advance events")
    else:
        back = []
        prev_ts = prev_tgt = None
        for i, (ts, dur, tgt) in enumerate(d.advances):
            if prev_ts is not None and ts < prev_ts - tol:
                back.append("advance#%d clock %.6f < %.6f" % (i, ts, prev_ts))
            if tgt is not None and prev_tgt is not None and tgt < prev_tgt:
                back.append("advance#%d target %s < %s" % (i, tgt, prev_tgt))
            prev_ts = ts if prev_ts is None else max(prev_ts, ts)
            prev_tgt = tgt if tgt is not None else prev_tgt
        subs["faketime_advances"] = sub(PASS if len(back) <= t["max_violations"] else FAIL,
                                        {"advances": len(d.advances), "backward": len(back)}, None, back, cap=cap)
    if run.flux is None:
        subs["flux_eventlog_per_job"] = sub(NE, reason="no Flux eventlog")
    else:
        order = ["submit", "validate", "depend", "priority", "alloc", "start", "finish", "release", "free", "clean"]
        off = []
        for jid, v in run.flux.items():
            seq = [v.get(k) for k in order if v.get(k) is not None]
            if any(b < a - tol for a, b in zip(seq, seq[1:])):
                off.append(jid)
        subs["flux_eventlog_per_job"] = sub(PASS if len(off) <= t["max_violations"] else FAIL,
                                            {"jobs": len(run.flux), "jobs_with_backward_events": len(off)}, None, off,
                                            cap=cap)
    if run.jobs is None:
        subs["ff_per_job"] = sub(NE, reason="no flux-fiction job records")
        subs["submit_vs_trace"] = sub(NE, reason="no flux-fiction job records")
    else:
        off = [jid for jid, j in run.jobs.items()
               if None not in (j["submit"], j["start"], j["finish"])
               and not (j["submit"] - tol <= j["start"] <= j["finish"] + tol)]
        subs["ff_per_job"] = sub(PASS if len(off) <= t["max_violations"] else FAIL,
                                 {"jobs": len(run.jobs), "jobs_out_of_order": len(off)}, None, off, cap=cap)
        ref, src = {}, None
        if run.trace is not None:
            for jid, j in run.jobs.items():
                ti = j["trace_idx"]
                if ti is not None and 0 <= ti < len(run.trace) and run.trace[ti]["submit"] is not None:
                    ref[jid] = run.trace[ti]["submit"]
            src = "input trace %s" % run.inputs["trace"]
        elif t["allow_dftracer_submit_reference"] and d is not None and d.submit_ts:
            for jid, j in run.jobs.items():
                if j["trace_idx"] in d.submit_ts:
                    ref[jid] = d.submit_ts[j["trace_idx"]]
            src = "DFTracer job_submit ts (emulator's parsed copy; cannot detect a wrong trace)"
        if not ref:
            subs["submit_vs_trace"] = sub(NE, reason="input trace not available (%s)" % (
                "; ".join(run.notes) or "no input.csv / job_traces"))
        else:
            errs = [(jid, run.jobs[jid]["submit"] - r) for jid, r in ref.items() if run.jobs[jid]["submit"] is not None]
            off = [jid for jid, e in sorted(errs, key=lambda x: -abs(x[1])) if abs(e) > t["submit_match_tol_s"]]
            subs["submit_vs_trace"] = sub(PASS if len(off) <= t["max_violations"] else FAIL,
                                          {"jobs": len(errs), "max_abs_error_s": rnd(max((abs(e) for _, e in errs), default=0)),
                                           "reference": src, "jobs_over_tol": len(off)}, None, off, cap=cap)
    return combine(subs, cap, threshold=thr)


def _busy(run, start_get, end_get, cap_nodes):
    ev = []
    for jid, j in run.jobs.items():
        s, e = start_get(jid, j), end_get(jid, j)
        # allocated nodes when recorded; the requested count otherwise
        n = len(j["nodes"]) if j["nodes"] else j["nnodes"]
        if s is None or n is None:
            continue
        if e is None:
            e = math.inf
        ev.append((s, 1, n, jid))
        ev.append((e, 0, -n, jid))   # frees sort before starts at equal time
    ev.sort(key=lambda x: (x[0], x[1]))
    busy, peak, peak_t, over, running = 0, 0, None, [], {}
    for t_, kind, dn, jid in ev:
        busy += dn
        if kind == 1:
            running[jid] = dn
            if busy > cap_nodes:
                over.append(jid)
        else:
            running.pop(jid, None)
        if busy > peak:
            peak, peak_t = busy, t_
    return peak, peak_t, over, len(ev) // 2


def _double_booked(run, start_get, end_get):
    """Jobs that start on a node an earlier job still holds."""
    out = []
    for L in _node_intervals(run, start_get, end_get).values():
        held_until, holder = -math.inf, None
        for s, e, jid in L:
            if s < held_until and jid != holder and jid not in out:
                out.append(jid)
            if e > held_until:
                held_until, holder = e, jid
    return out


def c12(run, cfg, cap):
    t = cfg["c12"]
    n, nsrc = run.graph_nodes()
    thr = {"graph_nodes": n, "graph_nodes_source": nsrc, "max_violations": t["max_violations"]}
    if run.jobs is None:
        return result(NE, reason="no flux-fiction job records", threshold=thr, cap=cap)
    if n is None:
        return result(NE, reason="graph node count unknown (no nnodes in config, no summary capacity, no resource_R)",
                      threshold=thr, cap=cap)
    if not any(j["nnodes"] is not None or j["nodes"] for j in run.jobs.values()):
        return result(NE, reason="no per-job node counts", threshold=thr, cap=cap)
    subs = {}
    for clk in t["clocks"]:
        if clk == "ff":
            peak, pt, over, nj = _busy(run, lambda i, j: j["start"], lambda i, j: j["finish"], n)
        elif clk == "flux_eventlog":
            if run.flux is None or not any(v.get("alloc") is not None and v.get("free") is not None for v in run.flux.values()):
                subs[clk] = sub(NE, reason="no Flux alloc/free", supplementary=True)
                continue
            peak, pt, over, nj = _busy(run, lambda i, j: _flux(run, i, "alloc"), lambda i, j: _flux(run, i, "free"), n)
        else:
            continue
        measured = {"peak_busy_nodes": peak, "peak_at": rnd(pt), "starts_exceeding_graph": len(over), "jobs": nj}
        bad = list(over)
        if _have_nodes(run):
            if clk == "ff":
                dbl = _double_booked(run, lambda i, j: j["start"], lambda i, j: j["finish"])
            else:
                dbl = _double_booked(run, lambda i, j: _flux(run, i, "alloc"), lambda i, j: _flux(run, i, "free"))
            measured["node_count_source"] = "allocated nodelist"
            measured["jobs_on_a_busy_node"] = len(dbl)
            bad += [j for j in dbl if j not in over]
        else:
            # Requested counts still catch two jobs sharing a node (the sum
            # exceeds the graph); they miss a job given more nodes than asked.
            measured["node_count_source"] = "requested nnodes (no nodelist recorded)"
        subs[clk] = sub(PASS if len(bad) <= t["max_violations"] else FAIL, measured, None, bad, cap=cap)
    peaks = [s["measured"]["peak_busy_nodes"] for s in subs.values() if s.get("measured")]
    extra = {}
    log = first_existing(run.child / "emu.log")
    if log is not None:
        try:
            with open(log, errors="replace") as fh:
                extra["emu_log_oversubscribed_lines"] = sum(1 for l in fh if "over-subscribed" in l)
        except OSError:
            pass
    return combine(subs, cap, measured={"peak_busy_nodes": max(peaks) if peaks else None, **extra}, threshold=thr)


# --------------------------------------------------------------------------
# driver
# --------------------------------------------------------------------------
def load_config(path=None):
    cfg = load_toml(DEFAULT_CONFIG) or {}
    if path:
        user = load_toml(path)
        if user is None:
            raise SystemExit("cannot read config %s" % path)
        for k, v in user.items():
            if isinstance(v, dict):
                cfg.setdefault(k, {}).update(v)
            else:
                cfg[k] = v
    return cfg


def check_run(run_dir, cfg, expect=None, trace=None, nnodes=None):
    if is_locked(run_dir):
        raise SystemExit("refusing to open locked clean-room path %s" % run_dir)
    run = Run(run_dir, trace=trace, nnodes=nnodes)
    cap = int(cfg["general"]["max_offenders"])
    out = {"ff_check_version": VERSION, "run_dir": str(run.run_dir), "layout": run.layout,
           "checked_at": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
           "start_time_source": run.config.get("start_time_source"), "queue_policy": run.policy(),
           "criteria": {}}
    fns = {"C1": c1, "C2": lambda r, c, k: c2(r, c, k, expect), "C3": c3, "C4": c4, "C5": c5, "C6": c6, "C7": c7,
           "C8": c8, "C9": c9, "C10": c10, "C11": c11, "C12": c12}
    for cid in CRITERIA:
        try:
            r = fns[cid](run, cfg, cap)
        except Exception as e:  # a checker bug must never look like a pass
            r = result(NE, reason="checker error: %s: %s" % (type(e).__name__, e), cap=cap)
        out["criteria"][cid] = {"name": NAMES[cid], **r}
    out["inputs"] = run.inputs
    if run._dft is not None:
        out["dftracer"] = {"events": run._dft.n_events, "time_metric": sorted(run._dft.scales),
                           "fluxion_spans_kept": len(run._dft.span_ts), "faketime_advances": len(run._dft.advances)}
    out["notes"] = run.notes
    out["summary"] = {s: [c for c in CRITERIA if out["criteria"][c]["status"] == s] for s in (PASS, FAIL, NE)}
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("run_dir")
    ap.add_argument("--config", help="thresholds TOML (default: thresholds.toml beside this script)")
    ap.add_argument("--out", help="output check.json (default RUN_DIR/check.json)")
    ap.add_argument("--expect", help="expected provenance JSON for C2")
    ap.add_argument("--trace", help="input trace CSV, if not in the run dir")
    ap.add_argument("--nnodes", type=int, help="graph node count override for C12")
    a = ap.parse_args(argv)
    cfg = load_config(a.config)
    expect = load_json(a.expect) if a.expect else None
    if a.expect and expect is None:
        raise SystemExit("cannot read --expect %s" % a.expect)
    out = check_run(a.run_dir, cfg, expect, a.trace, a.nnodes)
    if a.config:
        out["config_file"] = str(Path(a.config).resolve())
    else:
        out["config_file"] = str(DEFAULT_CONFIG)
    dest = Path(a.out) if a.out else Path(a.run_dir) / "check.json"
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    with open(tmp, "w") as fh:
        json.dump(out, fh, indent=2, default=str)
        fh.write("\n")
    os.replace(tmp, dest)
    line = " ".join("%s=%s" % (c, {"pass": "P", "fail": "F", "not_evaluable": "-"}[out["criteria"][c]["status"]])
                    for c in CRITERIA)
    print("%s  %s  -> %s" % (line, out["run_dir"], dest))
    return 0


if __name__ == "__main__":
    sys.exit(main())
