"""Column lineage with the day's bad data on it. The graph comes from the dbt
manifest (pulled from the artifacts volume or posted here); the overlay comes
from the hub's staging DQ flags, the day's test results, the file registry and
the schema registry."""
from __future__ import annotations

import json

from fastapi import APIRouter, HTTPException, Query, Request

from ..ingest import verify
from ..lineage import build_from_manifest, graph_for, trace
from ..store import repo
from .deps import conf, date_param, sources

router = APIRouter()


@router.get("/lineage")
def manifests():
    return {"manifests": repo.lineage_manifests()}


@router.get("/lineage/{dag_id}")
def graph(request: Request, dag_id: str, date: str | None = None, model: str | None = None, pipeline: str | None = None, focus: str | None = None,
          overlay: bool = True):
    """The graph for a DAG's dbt manifest, narrowed to a pipeline's staging models (default: the pipeline whose dag_id this is) or to one model."""
    s = conf(request)
    pid = pipeline or next((p.id for p in s.pipelines if p.dag_id == dag_id), None)
    g = graph_for(s, sources(request), dag_id, date_param(date), model=model, pipeline_id=pid, focus=focus, with_overlay=overlay)
    return g


STAGE_ORDER = {"SRC": 0, "STG1": 1, "STG2": 2, "DWH": 3}


def _manifest_models(dag_id: str) -> tuple[dict | None, dict]:
    from ..store import repo as _repo
    man = _repo.latest_manifest(dag_id)
    return man, ((man or {}).get("models_by_name") or {})


@router.get("/lineage/{dag_id}/models")
def models_(request: Request, dag_id: str, date: str | None = None):
    """Every model the pipeline's manifest knows, by layer: what the YAML says about it, how it is built, what it reads, what
    tests it carries, and for the date how many of its columns hold rows or fail a test."""
    s = conf(request)
    man, models = _manifest_models(dag_id)
    if not man:
        return {"available": False, "reason": "no dbt manifest has been read yet (mount the artifacts, post one to /ingest/manifest, or run dbt compile)", "models": []}
    g = graph_for(s, sources(request), dag_id, date_param(date), pipeline_id=next((p.id for p in s.pipelines if p.dag_id == dag_id or p.id == dag_id), None)) if date else None
    per_model: dict[str, dict] = {}
    for n in (g or {}).get("nodes") or []:
        a = per_model.setdefault(n.get("model_name") or n["table"], {"held": 0, "failing": 0, "warning": 0})
        a["held"] += int(n.get("bad") or 0)
        st = (n.get("test") or {}).get("status")
        if st in ("fail", "error", "failed"):
            a["failing"] += 1
        elif st == "warn":
            a["warning"] += 1
    uid_name = {m["uid"]: name for name, m in models.items()}
    out = []
    for name, m in models.items():
        doc, logic = m.get("doc") or {}, m.get("logic") or {}
        out.append({"name": name, "uid": m["uid"], "stage": m.get("stage"), "sublayer": m.get("sublayer") or "", "layer": {"SRC": "file", "STG1": "RAW", "STG2": "staging and intermediate", "DWH": "marts"}.get(m.get("stage"), m.get("stage")),
                    "resource_type": m.get("resource_type"), "table": m.get("table"), "schema": m.get("schema"), "tags": m.get("tags") or [], "path": doc.get("path"),
                    "description": doc.get("description") or "", "materialized": doc.get("materialized") or ("source" if m.get("resource_type") == "source" else ""),
                    "incremental_strategy": doc.get("incremental_strategy") or "", "unique_key": doc.get("unique_key") or [],
                    "columns": len(m.get("columns") or []), "documented_columns": len(doc.get("columns_doc") or {}), "tests": sum(len(v) for v in (m.get("tests") or {}).values()),
                    "required": m.get("required") or [], "reads": [uid_name.get(d, d.split(".")[-1]) for d in (m.get("depends_on") or [])], "read_by": [n2 for n2, m2 in models.items() if m["uid"] in (m2.get("depends_on") or [])],
                    "joins": len(logic.get("joins") or []), "filters": len(logic.get("filters") or []), "aggregates": logic.get("aggregates") or [], "ctes": len(logic.get("ctes") or []),
                    "unresolved": m.get("unresolved"), **(per_model.get(name) or {"held": 0, "failing": 0, "warning": 0})})
    out.sort(key=lambda x: (STAGE_ORDER.get(x["stage"], 9), x["name"]))
    return {"available": True, "manifest_hash": man["manifest_hash"], "built_at": str(man.get("built_at") or ""), "business_date": date_param(date) if date else None,
            "layers": [{"stage": st, "layer": lbl, "models": sum(1 for x in out if x["stage"] == st)} for st, lbl in (("SRC", "file"), ("STG1", "RAW"), ("STG2", "staging and intermediate"), ("DWH", "marts"))],
            "models": out}


@router.get("/lineage/{dag_id}/model/{name}")
def model_(request: Request, dag_id: str, name: str, date: str | None = None):
    """One model in full: its documentation, how it is built (reads, joins, filters, grouping, CTEs), every column with its
    description, its rule (the column's own expression), where it comes from, the tests on it and their result for the date, the
    rows held on it; and the models downstream."""
    s = conf(request)
    man, models = _manifest_models(dag_id)
    m = models.get(name) or next((x for x in models.values() if x.get("table", "").upper() == name.upper() or x.get("uid") == name), None)
    if not man or not m:
        raise HTTPException(404, "no such model in the manifest" if man else "no dbt manifest has been read yet")
    bd = date_param(date) if date else None
    g = graph_for(s, sources(request), dag_id, bd or "1970-01-01", pipeline_id=next((p.id for p in s.pipelines if p.dag_id == dag_id or p.id == dag_id), None), model=name, with_overlay=bool(bd))
    nodes = [n for n in (g.get("nodes") or []) if (n.get("model_name") or "").lower() == name.lower() or n.get("model") == m["uid"]]
    by_id = {n["id"]: n for n in g.get("nodes") or []}
    incoming: dict[str, list] = {}
    for e in g.get("edges") or []:
        incoming.setdefault(e["to"], []).append(e)
    uid_name = {x["uid"]: nm for nm, x in models.items()}
    doc = m.get("doc") or {}
    cols = []
    seen = set()
    for n in sorted(nodes, key=lambda x: x["column"]):
        seen.add(n["column"].upper())
        ins = incoming.get(n["id"]) or []
        cols.append({"column": n["column"], "description": (doc.get("columns_doc") or {}).get(n["column"].upper(), {}).get("description", ""), "data_type": n.get("type") or (doc.get("columns_doc") or {}).get(n["column"].upper(), {}).get("data_type"),
                     "rule": next((e.get("expression") for e in ins if e.get("expression")), "") or next((e.get("transform") for e in ins if e.get("transform") and e.get("transform") != "1:1"), "") or ("copied as is" if ins else ""),
                     "from": sorted({f"{by_id[e['from']]['table']}.{by_id[e['from']]['column']}" for e in ins if e["from"] in by_id}),
                     "required": bool(n.get("required")), "tests": (m.get("tests") or {}).get(n["column"].upper(), []), "test": n.get("test"), "held": int(n.get("bad") or 0), "reason": n.get("reason"), "status": n.get("status")})
    for c, d in (doc.get("columns_doc") or {}).items():       # documented in YAML but not in the catalog or the SQL yet
        if c not in seen:
            cols.append({"column": c, "description": d.get("description", ""), "data_type": d.get("data_type"), "rule": "", "from": [], "required": False, "tests": (m.get("tests") or {}).get(c, []), "test": None, "held": 0, "reason": None, "status": "documented only"})
    return {"name": name, "uid": m["uid"], "stage": m.get("stage"), "table": m.get("table"), "schema": m.get("schema"), "resource_type": m.get("resource_type"), "tags": m.get("tags") or [],
            "doc": {k: v for k, v in doc.items() if k != "columns_doc"}, "logic": m.get("logic"), "unresolved": m.get("unresolved"), "required": m.get("required") or [],
            "reads": [uid_name.get(d, d.split(".")[-1]) for d in (m.get("depends_on") or [])], "read_by": [n2 for n2, m2 in models.items() if m["uid"] in (m2.get("depends_on") or [])],
            "model_tests": (m.get("tests") or {}).get("*", []), "columns": cols, "business_date": bd, "manifest_hash": man["manifest_hash"]}


@router.get("/lineage/{dag_id}/trace")
def trace_(request: Request, dag_id: str, node: str = Query(..., min_length=3), date: str | None = None, pipeline: str | None = None):
    s = conf(request)
    pid = pipeline or next((p.id for p in s.pipelines if p.dag_id == dag_id), None)
    g = graph_for(s, sources(request), dag_id, date_param(date), pipeline_id=pid)
    if not g.get("available"):
        raise HTTPException(404, g.get("reason"))
    t = trace(g, node)
    if not t["node"]:
        raise HTTPException(404, "no such column in the graph")
    return t


@router.post("/ingest/manifest", status_code=202)
async def ingest_manifest(request: Request):
    """Body: {dag_id, manifest, catalog?}. The manifest's compiled SQL is parsed in memory and dropped; only the edges are kept."""
    raw = await request.body()
    v = verify(raw, dict(request.headers))
    if v not in ("ok", "unsigned"):
        raise HTTPException(401, v)
    try:
        body = json.loads(raw or b"{}")
    except ValueError as e:
        raise HTTPException(400, "body is not JSON") from e
    man = (body or {}).get("manifest")
    if not isinstance(man, dict) or not (man.get("nodes") or man.get("sources")):
        raise HTTPException(422, "manifest with nodes is required")
    built = build_from_manifest(man, body.get("catalog"), str(body.get("dag_id") or ""))
    return repo.save_lineage(built)
