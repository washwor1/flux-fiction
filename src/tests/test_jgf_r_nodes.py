"""Node lists and counts from a JGF-only R (Fluxion's jgf / jgf_shorthand match formats)."""
from flux_fiction._adapters.flux.stats import nodes_from_R
from flux_fiction._outputs.vis import _allocated_counts_from_r, _jobspec_resource_counts


def _vtx(uniq, type_, id_, rank=-1, name=None, exclusive=False):
    md = {"type": type_, "id": id_, "rank": rank}
    if name is not None:
        md["name"] = name
    if exclusive:
        md["exclusive"] = True
    return {"id": str(uniq), "metadata": md}


# Shape written by jgf_match_writers_t::emit_json; under jgf_shorthand the
# cores of an exclusive node are omitted.
JGF_R = {
    "graph": {
        "nodes": [
            _vtx(0, "cluster", 0),
            _vtx(1, "rack", 3),
            _vtx(2, "node", 2152, exclusive=True),            # name == basename+id, omitted
            _vtx(3, "node", 2136, name="tuolumne2136", exclusive=True),
            _vtx(4, "node", 7, name="nodeX17", exclusive=True),  # name wins over id
        ],
        "edges": [],
    },
    "writer": "fluxion:jgf_shorthand",
}


def test_nodes_from_jgf_r():
    assert nodes_from_R(JGF_R) == [17, 2136, 2152]


def test_nodes_from_jgf_r_string_and_scheduling_key():
    import json
    assert nodes_from_R(json.dumps(JGF_R)) == [17, 2136, 2152]
    assert nodes_from_R({"version": 1, "scheduling": JGF_R}) == [17, 2136, 2152]


def test_nodes_from_rv1_nodelist_preferred():
    r = {"version": 1, "execution": {"R_lite": [{"rank": "0-1", "children": {"core": "0-3"}}],
                                     "nodelist": ["node[4-5]"]},
         "scheduling": JGF_R}
    assert nodes_from_R(r) == [4, 5]


def test_nodes_from_bad_r():
    assert nodes_from_R(None) == []
    assert nodes_from_R("not json") == []
    assert nodes_from_R({"graph": {"nodes": []}}) == []


def test_allocated_counts_from_jgf_r_counts_nodes_only():
    assert _allocated_counts_from_r(JGF_R) == {"node": 3.0}


def test_allocated_counts_from_rv1_unchanged():
    r = {"version": 1, "execution": {"R_lite": [{"rank": "0-1", "children": {"core": "0-3"}}]}}
    assert _allocated_counts_from_r(r) == {"node": 2.0, "core": 8.0}


def test_jobspec_leaf_node_counted_once():
    js = {"resources": [{"type": "node", "count": 128, "exclusive": True}]}
    assert _jobspec_resource_counts(js) == {"node": 128.0}


def test_jobspec_node_with_children_counted_once():
    js = {"resources": [{"type": "node", "count": 2,
                         "with": [{"type": "slot", "count": 1, "label": "task",
                                   "with": [{"type": "core", "count": 4}]}]}]}
    assert _jobspec_resource_counts(js) == {"node": 2.0, "core": 8.0}
