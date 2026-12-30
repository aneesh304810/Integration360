"""The cost meter and the control evidence: two answers the hub gives when cost and control are the argument."""
from __future__ import annotations

from datetime import datetime, timedelta

from fastapi import APIRouter, Query, Request
from fastapi.responses import PlainTextResponse

from ..engine.cost import cost_report, load_rates
from ..engine.evidence import evidence_for, evidence_markdown
from ..store import repo
from .deps import conf, date_param, sources

router = APIRouter()


@router.get("/cost")
def cost(request: Request, days: int = Query(31, ge=1, le=400), to: str | None = None):
    """What each business date cost to run and what the same minutes would cost on Databricks, over a window."""
    s = conf(request)
    end = date_param(to)
    start = (datetime.fromisoformat(end) - timedelta(days=days - 1)).date().isoformat()
    runs, tasks, _ = repo.recent(days + 7)
    dates = [r.get("business_date") for r in runs]
    want = sorted({str(d)[:10] for d in dates if d and start <= str(d)[:10] <= end})
    rep = cost_report(runs, tasks, s.pipelines, repo.file_states, load_rates(), dates=want or None)
    rep["window"] = {"from": start, "to": end, "days": days}
    return rep


@router.get("/evidence")
def evidence(request: Request, date: str | None = None, format: str | None = None):
    """The control evidence for one business date; `format=md` returns it as a document."""
    ev = evidence_for(date_param(date), conf(request), sources(request))
    if (format or "").lower() in ("md", "markdown", "text"):
        return PlainTextResponse(evidence_markdown(ev), media_type="text/markdown; charset=utf-8")
    return ev
