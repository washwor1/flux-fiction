"""Unit tests for ff_check on small synthetic runs.

    /collab/usr/gapps/python/toss_4_x86_64_ib/anaconda3-2025.3.1/bin/python3 -m pytest util/ff_check

The base fixture is a consistent 4-job run on a 4-node graph (all criteria
pass); each fail test injects one fault into that run.
"""
import copy
import csv
import gzip
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ff_check  # noqa: E402

F58 = ff_check.F58


def f58(n):
    s = ""
    while n:
        n, r = divmod(n, 58)
        s = F58[r] + s
    return "f" + s


# trace_idx, submit, runtime, nnodes, START, nodes
BASE_JOBS = [
    (0, 1000.0, 50.0, 2, 1000.004, ["0", "1"]),
    (1, 1001.0, 30.0, 1, 1001.004, ["2"]),
    (2, 1002.0, 20.0, 3, 1050.010, ["0", "1", "3"]),   # waits for job 0's nodes
    (3, 1003.0, 10.0, 1, 1031.010, ["2"]),             # backfills behind job 2 on job 1's node
]
JUMPS = [(1001.02, 1031.0), (1031.02, 1050.0), (1050.03, 1070.0)]


def base_spec():
    jobs = []
    for ti, sub, rt, nn, st, nodes in BASE_JOBS:
        jid = 1000 + ti * 77
        fin = st + rt
        jobs.append({
            "ti": ti, "id": jid, "jobid": f58(jid), "submit": sub, "runtime": rt, "nnodes": nn,
            "start": st, "finish": fin, "nodes": list(nodes),
            "flux": {"submit": sub + 0.001, "validate": sub + 0.0015, "depend": sub + 0.002,
                     "priority": sub + 0.0025, "alloc": st - 0.002, "start": st + 0.001,
                     "finish": fin + 0.001, "release": fin + 0.0015, "free": fin + 0.002, "clean": fin + 0.003},
        })
    return {"jobs": jobs, "trace": [(j["submit"], j["runtime"]) for j in jobs], "nnodes": 4,
            "status": {"state": "succeeded", "return_code": 0, "jobs_completed": 4, "jobs_total": 4},
            "jumps": list(JUMPS), "extra_spans": [], "reservations": [], "match_shift": {},
            "provenance": {"schema": "ff-run-provenance/1", "host": "tuolumne1013",
                           "flux_fiction": {"commit": "abc123"},
                           "builds": {"build_id": "b1", "fluxion_commit": "v0.57.0+f74e4bbb",
                                      "flux_core_commit": "v0.91.0+3575f9a9d", "libfaketime_commit": "2b95f2f",
                                      "container_image_digest": "731e8e43"},
                           "flux_versions_in_container": {"libflux-core": "0.91.0"},
                           "scheduler": {"queue_policy": "easy", "match_policy": "lonodex",
                                         "match_format": "jgf", "jgf_shorthand": False},
                           "config": {"sha256": "00", "start_time_source": "observed", "clock_mode": "quiescence"},
                           "faketime": {"mode": "shared"}, "input": {"sha256": "11"},
                           "dftracer_unified_trace": "/x/run1/dftracer"},
            "dft": True}


def dft_events(spec):
    ns = lambda t: int(round(t * 1e9))
    flx, ff = [], []
    for j in spec["jobs"]:
        a = j["flux"]["alloc"]
        m = a - 0.003 + spec["match_shift"].get(j["ti"], 0.0)
        flx.append(("sched_loop_active", a - 0.004, 0.002, {"real_ns": "2000000", "seq": "1"}, 11))
        if not spec.get("no_handle_match_success"):
            flx.append(("handle_match_success", m, 0.001,
                        {"jobid": str(j["id"]), "match_status": "ALLOCATED", "reserved": "false"}, 11))
        if spec.get("run_match_spans"):
            flx.append(("run_match", m - 0.001, 0.001, {"jobid": str(j["id"])}, 11))
        flx.append(("cancel_request_cb", j["flux"]["free"] - 0.0005, 0.0001, {}, 12))
    for jid_int, ts, at in spec["reservations"]:
        flx.append(("handle_match_success", ts, 0.001,
                    {"jobid": str(jid_int), "match_status": "RESERVED", "reserved": "true", "at": str(at)}, 11))
    for e in spec["extra_spans"]:
        name, ts, dur, tid = e[:4]
        flx.append((name, ts, dur, dict(e[4]) if len(e) > 4 else {}, tid))
    # emission order = span end time per thread (as DFTracer writes at span end)
    flx.sort(key=lambda e: e[1] + e[2])
    out = [{"name": "CM", "cat": "dftracer", "pid": p, "tid": p, "ph": "M",
            "args": {"name": "time_metric", "value": "NS", "source_file": src}}
           for p, src in ((10, "fluxion.pfw.gz"), (20, "ff.pfw.gz"))]
    for i, (name, ts, dur, args, tid) in enumerate(flx):
        out.append({"id": i, "name": name, "cat": "CPP_APP", "pid": 10, "tid": tid, "ts": ns(ts), "dur": ns(dur),
                    "ph": "X", "args": dict(args, source_file="fluxion.pfw.gz")})
    for a, b in spec["jumps"]:
        ff.append({"name": "faketime_advance", "cat": "simulation", "pid": 20, "tid": 20, "ts": ns(a),
                   "dur": ns(b - a), "ph": "X", "args": {"target_sim_time_s": int(b - 900), "source_file": "ff.pfw.gz"}})
    for j in spec["jobs"]:
        ff.append({"name": "job_submit", "cat": "simulation", "pid": 20, "tid": 20, "ts": ns(j["submit"]), "dur": 0,
                   "ph": "X", "args": {"trace_idx": j["ti"], "job_id": "", "source_file": "ff.pfw.gz"}})
        ff.append({"name": "job_complete", "cat": "simulation", "pid": 20, "tid": 20, "ts": ns(j["start"]),
                   "dur": ns(j["runtime"]), "ph": "X",
                   "args": {"trace_idx": j["ti"], "job_id": j["jobid"], "source_file": "ff.pfw.gz"}})
    return out + ff


def write_dft(path, spec):
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt") as fh:
        fh.write("[\n")
        for e in dft_events(spec):
            fh.write(json.dumps(e) + "\n")
        fh.write("]\n")


def write_trace(path, spec):
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["Submit", "t_submit", "Elapsed", "elapsed_s", "Timelimit", "NNodes", "NCPUS"])
        for i, (sub, rt) in enumerate(spec["trace"]):
            nn = spec["jobs"][i]["nnodes"] if i < len(spec["jobs"]) else 1
            w.writerow(["", sub, "", rt, "01:00:00", nn, nn * 96])


def make_old(tmp, spec, with_trace=True):
    """Ensemble layout: RUN/child/{launch_config.toml,status.json,output/*.csv,dftracer/}."""
    run = tmp / "runs" / "0001_t1"
    child = run / "child"
    (child / "output").mkdir(parents=True)
    gen = tmp / "generated" / "t1"
    gen.mkdir(parents=True)
    trace = gen / "trace.csv"
    if with_trace:
        write_trace(trace, spec)
    (gen / "task.json").write_text(json.dumps({"trace_rows": len(spec["trace"]), "queue_policy": "easy"}))
    (child / "launch_config.toml").write_text(
        '[flux_fiction]\njob_traces = "%s"\nnnodes = %d\nstart_time_source = "%s"\n'
        % (trace, spec["nnodes"], spec.get("start_time_source", "observed")))
    (child / "status.json").write_text(json.dumps(spec["status"]))
    with open(child / "output" / "job_transitions.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["trace_idx", "jobid", "nnodes", "SUBMIT", "START", "FINISH", "REAL_SUBMIT", "REAL_START",
                    "REAL_FINISH", "FLUX_OBSERVED_START", "NODELIST"])
        for j in spec["jobs"]:
            w.writerow([j["ti"], j["jobid"], j["nnodes"], "%.6f" % j["submit"],
                        "" if j["start"] is None else "%.6f" % j["start"],
                        "" if j["finish"] is None else "%.6f" % j["finish"], "", "", "", "", ",".join(j["nodes"])])
    keys = ["submit", "validate", "depend", "priority", "alloc", "start", "finish", "release", "free", "clean"]
    with open(child / "output" / "eventlog.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["jobid"] + keys)
        for j in spec["jobs"]:
            w.writerow([j["jobid"]] + [repr(j["flux"][k]) for k in keys])
    if spec["dft"]:
        write_dft(child / "dftracer" / "unified-trace.pfw.gz", spec)
    return run


def make_new(tmp, spec):
    """New layout: RUN/{jobs.csv,config.toml,input.csv,provenance.json,wall_time.json,dftracer/}."""
    run = tmp / "newrun"
    run.mkdir()
    write_trace(run / "input.csv", spec)
    (run / "config.toml").write_text("nnodes = %d\nqueue_policy = \"easy\"\n" % spec["nnodes"])
    (run / "provenance.json").write_text(json.dumps(spec["provenance"]))
    (run / "wall_time.json").write_text(json.dumps(dict(spec["status"], wall_s=12.5)))
    with open(run / "jobs.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["jobid", "trace_idx", "submit", "alloc", "start", "end", "nodelist", "real_alloc"])
        for j in spec["jobs"]:
            w.writerow([j["jobid"], j["ti"], j["submit"], j["flux"]["alloc"], j["start"], j["finish"],
                        "n[%s]" % ",".join(j["nodes"]), 5.0])
    if spec["dft"]:
        write_dft(run / "dftracer" / "unified-trace.pfw.gz", spec)
    return run


CFG = ff_check.load_config()


def check(run, cfg=None, **kw):
    return ff_check.check_run(str(run), cfg or CFG, **kw)["criteria"]


def status(run, cid, **kw):
    return check(run, **kw)[cid]["status"]


@pytest.fixture
def spec():
    return base_spec()


# ---------------------------------------------------------------- base: all pass
def test_base_old_layout_passes_everything_evaluable(tmp_path, spec):
    spec["reservations"] = [(spec["jobs"][2]["id"], 1002.01, 1050.01)]
    c = check(make_old(tmp_path, spec))
    for cid in ["C1", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "C10", "C11", "C12"]:
        assert c[cid]["status"] == "pass", (cid, json.dumps(c[cid], default=str)[:600])
    assert c["C2"]["status"] == "not_evaluable"   # no provenance.json in old layout


def test_base_new_layout(tmp_path, spec):
    c = check(make_new(tmp_path, spec), expect=dict(spec["provenance"]))
    for cid in ["C1", "C2", "C3", "C5", "C6", "C7", "C9", "C10", "C11", "C12"]:
        assert c[cid]["status"] == "pass", (cid, json.dumps(c[cid], default=str)[:600])
    assert c["C10"]["subchecks"]["ff"]["measured"]["nodes_seen"] == 4   # n[0,1] hostlist expanded


# ---------------------------------------------------------------- C1
def test_c1_fail_missing_finish_and_rc(tmp_path, spec):
    spec["jobs"][3]["finish"] = None
    spec["status"]["return_code"] = 1
    r = check(make_old(tmp_path, spec))["C1"]
    assert r["status"] == "fail"
    assert spec["jobs"][3]["jobid"] in r["offending_job_ids"]


def test_c1_fail_job_count_short(tmp_path, spec):
    spec["trace"].append((1004.0, 5.0))          # 5 trace rows, 4 jobs ran
    r = check(make_old(tmp_path, spec))["C1"]
    assert r["status"] == "fail" and "trace_idx:4" in r["offending_job_ids"]


# ---------------------------------------------------------------- C2
def test_c2_pass_and_fail_and_ne(tmp_path, spec):
    run = make_new(tmp_path, spec)
    assert status(run, "C2", expect=dict(spec["provenance"])) == "pass"
    bad = dict(spec["provenance"], fluxion_build="v0.56.0-Debug")
    r = check(run, expect=bad)["C2"]
    assert r["status"] == "fail" and r["measured"]["mismatches"][0]["key"] == "fluxion_build"
    (run / "provenance.json").write_text(json.dumps({"policy": "easy"}))
    assert status(run, "C2") == "fail"           # required keys missing
    (run / "provenance.json").unlink()
    assert status(run, "C2") == "not_evaluable"


# ---------------------------------------------------------------- C3
def test_c3_fail(tmp_path, spec):
    spec["jobs"][1]["flux"]["alloc"] -= 0.5
    r = check(make_old(tmp_path, spec))["C3"]
    assert r["status"] == "fail" and r["offending_job_ids"] == [spec["jobs"][1]["jobid"]]
    assert r["measured"]["max_abs_start_minus_alloc_s"] == pytest.approx(0.502, abs=1e-6)


def test_c3_not_evaluable_without_eventlog(tmp_path, spec):
    run = make_old(tmp_path, spec)
    (run / "child" / "output" / "eventlog.csv").unlink()
    assert status(run, "C3") == "not_evaluable"


# ---------------------------------------------------------------- C4
def test_c4_fail_order(tmp_path, spec):
    spec["jobs"][1]["flux"]["alloc"] = 999.0     # Flux allocated job 1 before job 0; FF says after
    r = check(make_old(tmp_path, spec))["C4"]
    assert r["status"] == "fail"
    assert r["subchecks"]["alloc_ff_vs_flux"]["measured"]["order_disagreements"] >= 1


def test_c4_fail_dftracer_gap(tmp_path, spec):
    spec["match_shift"] = {2: -0.5}              # Fluxion matched job 2 0.5 s before Flux's alloc
    r = check(make_old(tmp_path, spec))["C4"]
    assert r["status"] == "fail" and r["subchecks"]["alloc_flux_vs_dftracer"]["status"] == "fail"


def test_c4_not_evaluable_without_dftracer(tmp_path, spec):
    spec["dft"] = False
    assert status(make_old(tmp_path, spec), "C4") == "not_evaluable"


# ---------------------------------------------------------------- C5
def test_c5_fail_jump_inside_fluxion_span(tmp_path, spec):
    spec["extra_spans"] = [("run_match", 1001.01, 30.0, 13)]   # open across the 1001.02 -> 1031 jump
    r = check(make_old(tmp_path, spec))["C5"]
    assert r["status"] == "fail"
    assert r["subchecks"]["jumps_in_fluxion_spans"]["measured"]["jumps_inside_spans"] == 1


def test_c5_fail_jump_inside_alloc_start_window(tmp_path, spec):
    j = spec["jobs"][1]
    j["flux"]["start"] = 1031.5                  # Flux start after the jump: Gate 3 open
    r = check(make_old(tmp_path, spec))["C5"]
    assert r["status"] == "fail"
    assert r["subchecks"]["jumps_in_flux_rpc_windows"]["offending_job_ids"] == [j["jobid"]]


def test_c5_match_to_alloc_passes_when_alloc_follows_match(tmp_path, spec):
    spec["run_match_spans"] = True
    m = check(make_old(tmp_path, spec))["C5"]["subchecks"]["jumps_in_match_to_alloc"]
    assert m["status"] == "pass" and m["measured"]["jobs"] == 4
    assert m["measured"]["max_window_s"] < 0.01


def test_c5_fail_jump_between_match_and_alloc(tmp_path, spec):
    # Acceptance test 3: Gate 3 off lets the clock jump after Fluxion's
    # decision but before Flux posts alloc. alloc->start stays closed.
    spec["run_match_spans"] = True
    j = spec["jobs"][1]
    j["flux"]["alloc"], j["flux"]["start"] = 1031.5, 1031.501
    spec["match_shift"] = {1: 1001.0 - 1031.497}  # Fluxion decided at ~1001.0, before the jump
    r = check(make_old(tmp_path, spec))["C5"]
    m = r["subchecks"]["jumps_in_match_to_alloc"]
    assert r["status"] == "fail" and m["status"] == "fail"
    assert m["offending_job_ids"] == [j["jobid"]]
    assert r["subchecks"]["jumps_in_flux_rpc_windows"]["status"] == "pass"


def test_c5_match_to_alloc_uses_last_match_before_alloc(tmp_path, spec):
    # An earlier run_match for the same job (e.g. a reservation attempt before
    # the jump) is not the allocating decision.
    spec["run_match_spans"] = True
    j = spec["jobs"][2]                          # alloc 1050.008, after the 1031.02 -> 1050 jump
    spec["extra_spans"] = [("run_match", 1031.0, 0.001, 11, {"jobid": str(j["id"])})]
    m = check(make_old(tmp_path, spec))["C5"]["subchecks"]["jumps_in_match_to_alloc"]
    assert m["status"] == "pass"


def test_c9_falls_back_to_run_match_without_handle_match_success(tmp_path, spec):
    spec["no_handle_match_success"] = True
    spec["run_match_spans"] = True
    r = check(make_old(tmp_path, spec))["C9"]
    assert r["status"] == "pass" and "run_match" in r["measured"]["fluxion_time_source"]


def test_c9_fallback_fails_on_late_alloc(tmp_path, spec):
    spec["no_handle_match_success"] = True
    spec["run_match_spans"] = True
    spec["match_shift"] = {1: -5.0}              # Fluxion decided 5 s (emulated) before START
    r = check(make_old(tmp_path, spec))["C9"]
    assert r["status"] == "fail" and spec["jobs"][1]["jobid"] in r["offending_job_ids"]


def test_c5_not_evaluable_without_dftracer(tmp_path, spec):
    spec["dft"] = False
    assert status(make_old(tmp_path, spec), "C5") == "not_evaluable"


# ---------------------------------------------------------------- C6
def test_c6_fail_start_before_submit(tmp_path, spec):
    spec["jobs"][1]["start"] = 1000.5            # submit 1001
    r = check(make_old(tmp_path, spec))["C6"]
    assert r["status"] == "fail" and spec["jobs"][1]["jobid"] in r["offending_job_ids"]


def test_c6_fail_start_before_triggering_free(tmp_path, spec):
    j = spec["jobs"][2]
    j["start"], j["finish"] = 1049.0, 1069.0     # job 0 frees nodes 0,1 at 1050.004
    r = check(make_old(tmp_path, spec))["C6"]
    assert r["status"] == "fail"
    assert r["subchecks"]["ff"]["measured"]["starts_before_node_free"] == 1


# ---------------------------------------------------------------- C7
def test_c7_fail_ff_runtime(tmp_path, spec):
    spec["jobs"][1]["finish"] += 1.5
    spec["jobs"][1]["flux"]["finish"] += 1.5
    r = check(make_old(tmp_path, spec))["C7"]
    assert r["status"] == "fail" and r["offending_job_ids"] == [spec["jobs"][1]["jobid"]]
    assert "input trace" in r["reference"]


def test_c7_fail_flux_runtime_only(tmp_path, spec):
    spec["jobs"][0]["flux"]["finish"] += 3.0     # FF exact, Flux ran the job 3 s long
    r = check(make_old(tmp_path, spec))["C7"]
    assert r["status"] == "fail"
    assert r["subchecks"]["ff"]["status"] == "pass" and r["subchecks"]["flux_eventlog"]["status"] == "fail"


def test_c7_dftracer_reference_and_ne(tmp_path, spec):
    run = make_old(tmp_path, spec, with_trace=False)
    r = check(run)["C7"]
    assert r["status"] == "pass" and "job_complete" in r["reference"]
    cfg = copy.deepcopy(CFG)
    cfg["c7"]["allow_dftracer_runtime_reference"] = False
    assert check(run, cfg)["C7"]["status"] == "not_evaluable"


# ---------------------------------------------------------------- C8
def test_c8_fail_reservation_delayed_by_backfill(tmp_path, spec):
    # job 2 reserved for 1040 at 1002.01, but started 1050.01 while job 3 (behind it) backfilled at 1031
    spec["reservations"] = [(spec["jobs"][2]["id"], 1002.01, 1040.0)]
    r = check(make_old(tmp_path, spec))["C8"]
    assert r["status"] == "fail" and r["offending_job_ids"] == [spec["jobs"][2]["jobid"]]


def test_c8_not_evaluable_without_reservation_times(tmp_path, spec):
    assert status(make_old(tmp_path, spec), "C8") == "not_evaluable"


# ---------------------------------------------------------------- C9
def test_c9_fail(tmp_path, spec):
    spec["match_shift"] = {3: 5.0}
    r = check(make_old(tmp_path, spec))["C9"]
    assert r["status"] == "fail" and r["offending_job_ids"] == [spec["jobs"][3]["jobid"]]


# ---------------------------------------------------------------- C10
def test_c10_fail_shared_node(tmp_path, spec):
    spec["jobs"][3]["nodes"] = ["0"]             # job 0 holds node 0 until 1050
    r = check(make_old(tmp_path, spec))["C10"]
    assert r["status"] == "fail"
    assert set(r["offending_job_ids"]) == {spec["jobs"][0]["jobid"], spec["jobs"][3]["jobid"]}


def test_c10_not_evaluable_without_nodelist(tmp_path, spec):
    for j in spec["jobs"]:
        j["nodes"] = []
    assert status(make_old(tmp_path, spec), "C10") == "not_evaluable"


# ---------------------------------------------------------------- C11
def test_c11_fail_submit_vs_trace(tmp_path, spec):
    spec["trace"][2] = (1002.0 - 28800.0, 20.0)  # e.g. the t_submit timezone bug
    r = check(make_old(tmp_path, spec))["C11"]
    assert r["status"] == "fail" and r["subchecks"]["submit_vs_trace"]["offending_job_ids"] == [spec["jobs"][2]["jobid"]]


def test_c11_fail_clock_backward(tmp_path, spec):
    # a span that ends before the previous one on the same thread ended: the clock stepped back
    spec["extra_spans"] = [("run_match", 1070.0, 0.001, 14), ("run_match", 1060.0, 0.001, 14)]
    run = make_old(tmp_path, spec)
    # write the two spans in that (backward) emission order
    p = run / "child" / "dftracer" / "unified-trace.pfw.gz"
    ev = [json.loads(l) for l in gzip.open(p, "rt") if l.startswith("{")]
    rm = [e for e in ev if e.get("tid") == 14]
    rest = [e for e in ev if e.get("tid") != 14]
    rm.sort(key=lambda e: -e["ts"])
    with gzip.open(p, "wt") as fh:
        for e in rest + rm:
            fh.write(json.dumps(e) + "\n")
    r = check(run)["C11"]
    assert r["status"] == "fail" and r["subchecks"]["fluxion_thread_clock"]["measured"]["backward_steps"] == 1


def test_c11_not_evaluable_without_trace(tmp_path, spec):
    assert status(make_old(tmp_path, spec, with_trace=False), "C11") == "not_evaluable"


# ---------------------------------------------------------------- C12
def test_c12_fail(tmp_path, spec):
    spec["nnodes"] = 2                           # peak busy is 3
    r = check(make_old(tmp_path, spec))["C12"]
    assert r["status"] == "fail" and r["measured"]["peak_busy_nodes"] == 3


def test_c12_fail_double_booked_node_under_graph_size(tmp_path, spec):
    # job 3 lands on node 0 while job 0 holds it: busy count stays <= 4, but a node is shared
    spec["jobs"][3]["nodes"] = ["0"]
    r = check(make_old(tmp_path, spec))["C12"]
    assert r["measured"]["peak_busy_nodes"] <= 4
    assert r["status"] == "fail"
    assert spec["jobs"][3]["jobid"] in r["offending_job_ids"]
    for clk in ("ff", "flux_eventlog"):
        assert r["subchecks"][clk]["measured"]["node_count_source"] == "allocated nodelist"


def test_c12_counts_allocated_not_requested_nodes(tmp_path, spec):
    spec["nnodes"] = 3
    spec["jobs"][1]["nodes"] = []                # no nodelist anywhere -> requested counts (peak 3)
    for j in spec["jobs"]:
        j["nodes"] = []
    assert check(make_old(tmp_path / "a", spec))["C12"]["status"] == "pass"
    spec2 = base_spec()
    spec2["nnodes"] = 3
    spec2["jobs"][2]["nodes"] = ["0", "1", "3", "4"]   # asked for 3, given 4: peak 4 > 3
    r = check(make_old(tmp_path / "b", spec2))["C12"]
    assert r["status"] == "fail" and r["measured"]["peak_busy_nodes"] == 4


def test_c12_not_evaluable_without_graph_size(tmp_path, spec):
    run = make_old(tmp_path, spec)
    cfgp = run / "child" / "launch_config.toml"
    cfgp.write_text("\n".join(l for l in cfgp.read_text().splitlines() if not l.startswith("nnodes")) + "\n")
    assert status(run, "C12") == "not_evaluable"


# ---------------------------------------------------------------- helpers / CLI / batch
def test_jobid_and_hostlist():
    assert ff_check.jobid_int("f7zezVHR") == 266254417920
    assert ff_check.jobid_int("266254417920") == 266254417920
    assert ff_check.expand_hostlist("tuo[1-3,07],x9") == ["tuo1", "tuo2", "tuo3", "tuo07", "x9"]


def test_cli_and_batch(tmp_path, spec):
    import ff_check_batch
    run = make_old(tmp_path / "camp", spec)
    out = tmp_path / "o" / "check.json"
    assert ff_check.main([str(run), "--out", str(out)]) == 0
    d = json.loads(out.read_text())
    assert set(d["criteria"]) == set(ff_check.CRITERIA)
    assert ff_check_batch.find_runs(tmp_path / "camp") == [run.resolve()]
    assert ff_check_batch.main([str(tmp_path / "camp"), "--out-dir", str(tmp_path / "b"), "--jobs", "1"]) == 0
    rows = list(csv.DictReader(open(tmp_path / "b" / "summary.csv")))
    assert len(rows) == 1 and rows[0]["C3"] == "pass"


def test_locked_paths_refused():
    with pytest.raises(SystemExit):
        ff_check.check_run(ff_check.LOCKED[0], CFG)


# ---------------------------------------------------------------- replays (per experiment)
import ff_replays  # noqa: E402


def _replay(tmp, spec, name, policy, shift=0.0):
    import copy
    s = copy.deepcopy(spec)
    if shift:
        j = s["jobs"][-1]
        j["start"] += shift
        j["finish"] += shift
    sub = tmp / name
    sub.mkdir()
    run = make_new(sub, s)
    (run / "config.toml").write_text('nnodes = %d\nqueue_policy = "%s"\n' % (s["nnodes"], policy))
    p = json.loads((run / "provenance.json").read_text())
    p["scheduler"]["queue_policy"] = policy
    (run / "provenance.json").write_text(json.dumps(p))
    return run


def test_replays_fcfs_identical_pass_and_diverge_fail(tmp_path, spec):
    a = _replay(tmp_path, spec, "a", "fcfs")
    b = _replay(tmp_path, spec, "b", "fcfs", shift=0.01)
    (g,) = ff_replays.compare([a, b], CFG)
    assert g["status"] == "pass" and g["n_runs"] == 2
    c = _replay(tmp_path, spec, "c", "fcfs", shift=5.0)
    (g,) = ff_replays.compare([a, c], CFG)
    assert g["status"] == "fail" and g["max_wait_spread_s"] == pytest.approx(5.0)


def test_replays_backfill_reports_spread(tmp_path, spec):
    a = _replay(tmp_path, spec, "a", "easy")
    b = _replay(tmp_path, spec, "b", "easy", shift=5.0)
    (g,) = ff_replays.compare([a, b], CFG)
    assert g["status"] == "report" and g["jobs_with_spread_over_tie"] == 1


def test_replays_different_policies_not_grouped(tmp_path, spec):
    a = _replay(tmp_path, spec, "a", "fcfs")
    b = _replay(tmp_path, spec, "b", "easy")
    gs = ff_replays.compare([a, b], CFG)
    assert sorted(g["status"] for g in gs) == ["single", "single"]


def _shift_job(spec, k, dt):
    j = spec["jobs"][k]
    j["start"] += dt
    j["finish"] += dt
    for key in ("alloc", "start", "finish", "release", "free", "clean"):
        j["flux"][key] += dt


def test_replays_fcfs_small_drift_same_order_passes(tmp_path, spec):
    import copy
    a = _replay(tmp_path, spec, "a", "fcfs")
    s = copy.deepcopy(spec)
    _shift_job(s, 3, 0.8)                        # drift under 1 s, order unchanged
    b = _replay(tmp_path, s, "b", "fcfs")
    (g,) = ff_replays.compare([a, b], CFG)
    assert g["status"] == "pass" and g["order_mismatch"] is None
    assert g["max_wait_spread_s"] == pytest.approx(0.8)


def test_replays_fcfs_order_change_fails_even_with_small_drift(tmp_path, spec):
    import copy
    base = copy.deepcopy(spec)
    _shift_job(base, 0, 0.7)                     # job 0 allocates 0.3 s before job 1
    a = _replay(tmp_path, base, "a", "fcfs")
    s = copy.deepcopy(base)
    _shift_job(s, 0, 0.5)                        # ...and 0.2 s after it in this replay
    b = _replay(tmp_path, s, "b", "fcfs")
    (g,) = ff_replays.compare([a, b], CFG)
    assert g["status"] == "fail" and g["max_wait_spread_s"] == pytest.approx(0.5)
    assert g["order_mismatch"]["position"] == 0
    assert "scheduling order differs" in g["reason"]


# ---------------------------------------------------------------- lag_agnostic
def test_lag_agnostic_skips_flux_clock_agreement(tmp_path, spec):
    # START stamped well before Flux's alloc (the lag the mode removes).
    spec["start_time_source"] = "lag_agnostic"
    spec["run_match_spans"] = True
    spec["no_handle_match_success"] = True
    for j in spec["jobs"]:
        j["flux"]["alloc"] += 5.0
        j["flux"]["start"] += 5.0
        if j["flux"].get("free") is not None:
            j["flux"]["free"] += 5.0
    c = check(make_old(tmp_path, spec))
    assert c["C3"]["status"] == "not_evaluable" and "lag_agnostic" in c["C3"]["reason"]
    assert c["C4"]["subchecks"]["free_ff_vs_flux"]["status"] == "not_evaluable"
    assert c["C9"]["status"] == "not_evaluable"
    assert c["C4"]["subchecks"]["alloc_ff_vs_flux"]["status"] == "not_evaluable"
    assert c["C7"]["subchecks"]["flux_eventlog"]["status"] == "not_evaluable"
    assert c["C7"]["subchecks"]["ff"]["status"] == "pass"


def test_lag_agnostic_still_checks_node_overlap(tmp_path, spec):
    spec["start_time_source"] = "lag_agnostic"
    j = spec["jobs"][2]
    j["start"], j["finish"] = 1049.0, 1069.0     # on job 0's nodes before they free at 1050.004
    c = check(make_old(tmp_path, spec))
    assert c["C10"]["status"] == "fail" or c["C6"]["status"] == "fail"
