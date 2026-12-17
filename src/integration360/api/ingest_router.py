"""Push mode: Airflow's callbacks, dbt's post-run script and the check engines
post here. The body is verified (HMAC or bearer) before anything is parsed."""
from __future__ import annotations

import json

from fastapi import APIRouter, HTTPException, Request

from ..ingest import ingest_airflow, ingest_check, ingest_dbt, verify

router = APIRouter()


async def _body(request: Request) -> dict:
    raw = await request.body()
    v = verify(raw, dict(request.headers))
    if v not in ("ok", "unsigned"):
        raise HTTPException(401, v)
    try:
        return json.loads(raw or b"{}")
    except ValueError as e:
        raise HTTPException(400, "body is not JSON") from e


@router.post("/ingest/airflow", status_code=202)
async def airflow(request: Request):
    try:
        return ingest_airflow(await _body(request))
    except ValueError as e:
        raise HTTPException(422, str(e)) from e


@router.post("/ingest/dbt", status_code=202)
async def dbt(request: Request):
    try:
        return ingest_dbt(await _body(request))
    except ValueError as e:
        raise HTTPException(422, str(e)) from e


@router.post("/ingest/check", status_code=202)
async def check(request: Request):
    try:
        return ingest_check(await _body(request))
    except ValueError as e:
        raise HTTPException(422, str(e)) from e
