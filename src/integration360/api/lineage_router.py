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
