"""Health, the sources' connection state, the schema drift report, and a way to
run an observation cycle on demand."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Query, Request

from .. import __version__
from ..adapters import drift as schema_drift
from ..config import settings
from ..engine.observe import business_dates, observe, pull
from ..store import db, repo
from .deps import conf, date_param, sources

router = APIRouter()


@router.get("/health")
def health(request: Request):
    s = settings()
    return {"ok": db.ping(), "version": __version__, "store": s.store_url.split("://")[0], "signature": bool(s.webhook_secret), "token": bool(s.ingest_token),
            "pipelines": len(s.pipelines), "counts": repo.counts(), "sources": sources(request).status(),
            "scheduler": getattr(request.app.state, "scheduler", None) and request.app.state.scheduler.last_cycle}


@router.get("/sources")
def sources_(request: Request):
    return sources(request).status()


@router.post("/observe")
def observe_now(request: Request, date: str | None = None, back: int = Query(1, ge=0, le=10), pull_since_minutes: int = Query(0, ge=0, le=1440)):
    src = sources(request)
    pulled = pull(src, datetime.now(timezone.utc) - timedelta(minutes=pull_since_minutes)) if pull_since_minutes else None
    dates = [date_param(date)] if date else business_dates(back=back)
    res = observe(src, dates, conf(request))
    return {"pulled": pulled, "dates": res["dates"], "verdicts": len(res["verdicts"]), "gaps": res["gaps"], "divergences": res["divergences"],
            "drifts": res["drifts"], "alerts_raised": len(res["alerts_raised"]), "computed_at": res["computed_at"]}


@router.get("/schema/drift")
def drift(request: Request):
    src = sources(request)
    if not src.registry.available:
        return {"available": False, "reason": src.registry.reason or "no schema registry configured", "drifts": []}
    out, contracts = [], src.registry.contracts()
    for c in contracts:
        cols = src.control.raw_columns(c["raw_table"]) if (c.get("raw_table") and src.control.available) else []
        d = schema_drift(c, cols)
        if d:
            out.append(d)
    return {"available": True, "contracts": len(contracts), "drifts": out}
