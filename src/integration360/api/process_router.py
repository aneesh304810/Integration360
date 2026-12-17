"""API-7 process_router: one pipeline's runs, tasks and findings, and the bad rows
behind a finding, by file row number."""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query, Request

from ..adapters import classify
from ..store import repo
from .deps import date_param, sources

router = APIRouter()


@router.get("/runs/{dag_id}")
def runs(dag_id: str, limit: int = Query(20, ge=1, le=200), business_date: str | None = None):
    rs = repo.runs_for(dag_id, limit, date_param(business_date) if business_date else None)
    for r in rs:
        for t in r.get("tasks", []):
            if t.get("error_code"):
                t["error_class"] = classify(t["error_code"], "loader").get("cls")
    return {"dag_id": dag_id, "runs": rs, "verdicts": repo.verdicts(dag_id=dag_id, days=45)}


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
