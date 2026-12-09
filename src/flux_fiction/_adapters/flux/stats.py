import subprocess
import re
import json
from typing import Sequence, List, Union
import logging

logger = logging.getLogger(__name__)

#TODO See if I can not use subprocess here. Remove RPC comments
def get_module_stats(flux_handle, module_name: str) -> dict:
    """
    Get `flux module stats <name>` as a dict.
    """
    # try:
    #     return flux_handle.rpc("module.stats", payload={"name": module_name}).get()
    # except Exception:
    #     print("didnt work")
    
    out = subprocess.check_output(["flux", "module", "stats", module_name], text=True)
    return json.loads(out)

def get_kvs_stats(flux_handle) -> dict:
    st = get_module_stats(flux_handle, "content-sqlite")
    st.get("dbfile_size", 0)
    return st

def _expand_nodelist(nl: Union[str, Sequence[Union[str,int]]]) -> List[int]:
    """
    Convert typical Flux/host-style nodelists into integer node indices for lanes.
    Accepts:
      - "0,1,2-5,9"
      - "node[01-03,07]"  -> 1,2,3,7
      - ["node01","node02"] -> 1,2
      - [0,1,2]
    """
    if nl is None:
        return []
    if isinstance(nl, (list, tuple)):
        out = []
        for item in nl:
            if isinstance(item, int):
                out.append(item)
            else:
                m = re.search(r'(\d+)$', str(item))
                if m:
                    out.append(int(m.group(1)))
        return sorted(set(out))

    s = str(nl).strip()
    if not s:
        return []

    # bracketed ranges: prefix[1-3,7]
    m = re.match(r'^(.*)\[(.+)\]$', s)
    if m:
        inside = m.group(2)
        out = []
        for part in inside.split(','):
            part = part.strip()
            if '-' in part:
                a, b = part.split('-', 1)
                a, b = int(a), int(b)
                step = 1 if b >= a else -1
                for v in range(a, b + step, step):
                    out.append(v)
            else:
                out.append(int(part))
        return sorted(set(out))

    # plain list/ranges: "0,1,2-5,node12"
    out = []
    for part in s.split(','):
        part = part.strip()
        if not part:
            continue
        if '-' in part:
            a, b = part.split('-', 1)
            a, b = int(a), int(b)
            step = 1 if b >= a else -1
            out.extend(range(a, b + step, step))
        else:
            m = re.search(r'(\d+)$', part)
            out.append(int(m.group(1)) if m else int(part))
    return sorted(set(out))

def _jgf_node_ids(graph) -> List[int]:
    """Node indices of the node vertices in a JGF graph (a jgf/jgf_shorthand R).

    A vertex is ``{"id": ..., "metadata": {...}}`` (Fluxion's writer) or flat.
    Fluxion omits ``name`` when it equals basename+id, so the trailing digits
    of ``name`` when present, otherwise ``id``, give the same index that
    ``_expand_nodelist`` takes from a hostname.
    """
    out = set()
    for v in (graph or {}).get("nodes", []) or []:
        if not isinstance(v, dict):
            continue
        md = v.get("metadata") if isinstance(v.get("metadata"), dict) else v
        if md.get("type") != "node":
            continue
        name = md.get("name")
        m = re.search(r'(\d+)$', str(name)) if name else None
        if m:
            out.add(int(m.group(1)))
        elif isinstance(md.get("id"), int):
            out.add(md["id"])
    return sorted(out)


def nodes_from_R(r_obj) -> List[int]:
    """Allocated node indices from a job's R: RV1 ``execution.nodelist``, or the
    JGF in ``scheduling`` or at the top level. Fluxion's ``jgf``/``jgf_shorthand``
    match formats write R as JGF only, with no ``execution`` section, so Flux's
    job-list has no nodelist for those jobs."""
    if isinstance(r_obj, (str, bytes)):
        try:
            r_obj = json.loads(r_obj)
        except ValueError:
            return []
    if not isinstance(r_obj, dict):
        return []
    nl = (r_obj.get("execution") or {}).get("nodelist")
    if nl:
        # RV1 nodelist is a list of hostlist strings, e.g. ["node[4-5]"]
        items = [nl] if isinstance(nl, str) else list(nl)
        return sorted({n for item in items for n in _expand_nodelist(str(item))})
    for graph in (r_obj.get("graph"), (r_obj.get("scheduling") or {}).get("graph")):
        if isinstance(graph, dict):
            nodes = _jgf_node_ids(graph)
            if nodes:
                return nodes
    return []


def flux_nodelist_by_id(flux_handle, jobid) -> List[int]:
    try:
        from flux.job.list import job_list_id, get_job
        rpc = job_list_id(flux_handle, int(jobid), attrs=["all"])
        info = rpc.get_jobinfo()  
        nl = getattr(info, "nodelist", "")
        nodes = _expand_nodelist(nl)
        if nodes:
            return nodes

        # Try unfiltered dict for inactive jobs 
        jd = get_job(flux_handle, int(jobid))
        if jd:
            nodes = _expand_nodelist(jd.get("nodelist", ""))
            if nodes:
                return nodes
    except Exception:
        pass
    # job-list has no nodelist when R carries no execution section (jgf formats)
    try:
        import flux.job
        r = flux.job.job_kvs_lookup(flux_handle, int(jobid), keys=["R"])
        return nodes_from_R((r or {}).get("R"))
    except Exception:
        pass
    return []

