"""API-7 process_router: one pipeline's runs, tasks and findings, and the bad rows
behind a finding, by file row number."""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query, Request

from ..adapters import classify
from ..store import repo
from .deps import conf, date_param, sources

router = APIRouter()


@router.get("/runs/{dag_id}")
def runs(dag_id: str, limit: int = Query(20, ge=1, le=200), business_date: str | None = None):
    rs = repo.runs_for(dag_id, limit, date_param(business_date) if business_date else None)
    for r in rs:
        for t in r.get("tasks", []):
            if t.get("error_code"):
                t["error_class"] = classify(t["error_code"], "loader").get("cls")
    return {"dag_id": dag_id, "runs": rs, "verdicts": repo.verdicts(dag_id=dag_id, days=45)}


_RECENT: dict = {}    # (route, args) -> (store generation, built at, answer): the Day and Week views re-read nothing on a re-click


def _remembered(key, build, ttl: float = 120.0):
    from ..store import repo as _repo
    import time
    gen = _repo.generation()
    hit = _RECENT.get(key)
    if hit and hit[0] == gen and time.time() - hit[1] < ttl:
        return hit[2]
    out = build()
    if len(_RECENT) > 64:
        _RECENT.clear()
    _RECENT[key] = (gen, time.time(), out)
    return out


@router.get("/timelines")
def timelines_(request: Request, date: str | None = None, business_date: str | None = None, as_of: str | None = None, compare: str | None = None):
    """Time travel across every pipeline for one business date (see /timeline/{dag_id} for one)."""
    from ..engine.timeline import timelines
    bd = date_param(date or business_date)
    s = conf(request)
    return _remembered(("timelines", bd, as_of, compare), lambda: timelines(s.pipelines, bd, as_of, compare, src=sources(request), s=s))


@router.get("/timelines/range")
def timelines_range_(request: Request, to: str | None = None, days: int = Query(5, ge=1, le=10)):
    """The week view: the timelines of the last `days` business dates up to `to`, weekends and holidays named in between."""
    from ..engine.timeline import timelines_range
    s = conf(request)
    bd = date_param(to)
    return _remembered(("range", bd, days), lambda: timelines_range(s.pipelines, bd, days, src=sources(request), s=s))


@router.get("/calendar")
def calendar_(request: Request, from_: str | None = Query(None, alias="from"), to: str | None = None):
    """Every day between `from` and `to` with its kind (business, weekend, holiday), from the rules' calendar."""
    from ..engine.timeline import calendar
    return calendar(date_param(from_), date_param(to), s=conf(request))


@router.get("/timeline/{dag_id}")
def timeline_(request: Request, dag_id: str, date: str | None = None, business_date: str | None = None, as_of: str | None = None, compare: str | None = None):
    """Time travel on one pipeline and date: every event in the order it was seen (verdict changes, count changes, corrections, runs,
    notes), the date as it stands now, and, with as_of, as it stood at that moment plus what changed since; with as_of and compare,
    the difference between the two moments."""
    from ..engine.timeline import timeline
    bd = date_param(date or business_date)
    s = conf(request)
    p = s.pipeline(dag_id)
    # a pipeline id resolves to its pipeline, whose DAG may be shared: the history is read for that DAG, that pipeline
    return timeline(p.dag_id if p is not None and p.id == dag_id else dag_id, bd, as_of, compare, src=sources(request), pipeline=p, s=s)


@router.get("/dag/{dag_id}")
def dag(request: Request, dag_id: str, business_date: str | None = None, date: str | None = None):
    """The deployed DAG as Airflow runs it (serialised DAG, or the REST task list): tasks, edges, types, each task's dbt selector
    and the models it builds, laid out in levels, with the states of the latest run for the date folded in."""
    from ..adapters.dag_structure import with_states
    src = sources(request)
    structure = src.dag_structure(dag_id)
    if not structure:
        reason = ("the Airflow connectors are off: connect the metadata database (AIRFLOW_DB_URL) or the REST API (AIRFLOW_API_URL)"
                  if not getattr(src.airflow, "available", False) else "Airflow has no serialised DAG by this id, or the connector cannot read it" + (f"; the connector says: {src.airflow.reason}" if getattr(src.airflow, "reason", "") else ""))
        return {"dag_id": dag_id, "available": False, "reason": reason, "tasks": [], "edges": [], "levels": 0}
    bd = date_param(business_date or date) if (business_date or date) else None
    runs = repo.runs_for(dag_id, 1, bd)
    man = repo.latest_manifest(dag_id)
    out = with_states(structure, runs[0] if runs else None, (man or {}).get("models_by_name") or {})
    out["available"] = True
    out["manifest_hash"] = (man or {}).get("manifest_hash")
    return out


@router.get("/findings/{dag_id}")
def findings(dag_id: str, business_date: str | None = None, status: str | None = None, limit: int = Query(200, ge=1, le=1000)):
    rows = repo.tests_for(dag_id, date_param(business_date) if business_date else None, status, limit)
    return {"dag_id": dag_id, "findings": rows, "notes": repo.notes(dag_id)}


@router.get("/badrows")
def badrows(request: Request, stg: str, raw: str, business_date: str, cols: str = "", limit: int = Query(50, ge=1, le=200)):
    """The FAIL rows of a staging model for a date, joined back to the RAW table on FILE_REGISTRY_ID and FILE_ROW_NUMBER.
    Identifiers are allowlisted; the columns returned are the ones asked for, never the whole row."""
    bd = date_param(business_date)
    src = sources(request)
    if not src.hub.available:
        raise HTTPException(503, "the hub's Oracle schema is not connected")
    try:
        return src.hub.bad_rows(stg, raw, bd, [c for c in cols.split(",") if c.strip()], limit)
    except ValueError as e:
        raise HTTPException(400, str(e)) from e
