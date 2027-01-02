"""API-12 files_router: file ingestion analytics over a window of the registry, read-only, from the control schema."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, HTTPException, Query, Request

from ..engine.expectations import is_business_day
from ..engine.files import summarize
from .deps import conf, date_param, sources

router = APIRouter()


@router.get("/files/summary")
def files_summary(request: Request, days: int = Query(31, ge=1, le=400), to: str | None = None, retry_threshold: int | None = None):
    """Daily health, expected against received, error trends, reconciliation, retries, latency and the configuration
    inconsistencies, for the business dates in the window ending at `to` (default today)."""
    s, src = conf(request), sources(request)
    if not src.control.available:
        raise HTTPException(503, f"the control connection is not available: {getattr(src.source, 'reason', '') or 'not configured'}")
    now = datetime.now(timezone.utc)
    to_bd = date_param(to) if to else now.date().isoformat()
    from_bd = (datetime.fromisoformat(to_bd) - timedelta(days=days - 1)).date().isoformat()
    rules = s.rules.get("files") or {}
    rt = int(retry_threshold if retry_threshold is not None else rules.get("retry_threshold", 3))
    rows = src.control.registry_between(from_bd, to_bd)
    configs = src.control.configs()
    return summarize(rows, configs, from_bd=from_bd, to_bd=to_bd, retry_threshold=rt, lag_days=int(rules.get("lag_days", 2)), recurring_min=int(rules.get("recurring_min", 3)),
                     is_business_day=lambda d: is_business_day(d, s), now=now.replace(tzinfo=None), optional=s.optional_feeds)
