"""API-11 collect_router: the collection ledger. POST /collect runs one collection (the Airflow DAG and the initial load call
it); GET /collection says what was collected and whether the console should read live; GET /live/{dag_id} is that live read."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, HTTPException, Query, Request

from ..engine import collect as col
from ..engine.observe import business_dates
from ..ingest.verify import verify
from .deps import conf, date_param, sources

router = APIRouter()


@router.post("/collect", status_code=200)
async def collect(request: Request):
    """Body: {dates?: ["YYYY-MM-DD", ...] | since_days?: int, mode?: initial|scheduled|manual, requested_by?: str}. Signed like the
    ingest routes (X-I360-Signature or the bearer token). Runs synchronously; a long initial load should be posted date by date."""
    raw = await request.body()
    v = verify(raw, dict(request.headers))
    if v not in ("ok", "unsigned"):
        raise HTTPException(401, v)
    try:
        body = json.loads(raw or b"{}") or {}
    except ValueError as e:
        raise HTTPException(400, "body is not JSON") from e
    now = datetime.now(timezone.utc)
    if body.get("dates"):
        dates = [date_param(str(d)) for d in body["dates"]][:62]
    else:
        back = int(body.get("since_days") or 1)
        dates = business_dates(now.date(), back=min(max(back, 1), 62))
    since = now - timedelta(days=int(body.get("since_days") or 2) + 1)
    mode = str(body.get("mode") or "manual")[:20]
    who = str(body.get("requested_by") or "api")[:60]
    return col.collect(sources(request), dates, since, mode=mode, requested_by=who, s=conf(request), now=now)


@router.get("/collection")
def collection(request: Request, limit: int = Query(10, ge=1, le=100)):
    return col.state(conf(request), limit=limit)


@router.get("/live/{dag_id}")
def live(request: Request, dag_id: str, date: str | None = None, business_date: str | None = None):
    bd = date_param(date or business_date) if (date or business_date) else business_dates(back=0)[-1]
    s = conf(request)
    if not s.pipeline(dag_id):
        raise HTTPException(404, "no such pipeline")
    return col.live(sources(request), dag_id, bd, s)
