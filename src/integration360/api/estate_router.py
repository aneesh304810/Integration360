"""API-1 estate_router: the board. Four channels by three questions for one
business date, the per-dag summaries and history the console reads, the
rollups for the month grid, and search by identifier."""
from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Query, Request

from ..engine.rollups import CHANNELS
from ..engine.summary import _detail, history, own_failures, summarise
from ..store import repo
from .deps import conf, date_param

router = APIRouter()


@router.get("/estate")
def estate(request: Request, date: str | None = None):
    bd = date_param(date)
    s = conf(request)
    vs = repo.verdicts(business_date=bd)
    by = {v["dag_id"]: v for v in vs}
    rows = []
    for p in s.pipelines:
        v = by.get(p.dag_id)
        rows.append({"pipeline_id": p.id, "dag_id": p.dag_id, "name": p.name, "channel": p.channel, "domain": p.domain, "sla": p.sla,
                     "interfaces": list(p.interfaces), "staging": list(p.staging), "intermediate": list(p.intermediate), "marts": list(p.marts),
                     "topic": p.topic, "route": p.route, "loader": p.loader,
                     **({k: v.get(k) for k in ("completeness", "timeliness", "correctness", "status", "closed", "reason", "failed_task", "error_code", "held_rows", "failing_checks", "warnings", "computed_at")} if v
                        else {"completeness": "unknown", "timeliness": "unknown", "correctness": "unknown", "status": "none", "closed": "n/a", "reason": "not observed yet"})})
    cells = {}
    for ch in CHANNELS:
        chrows = [r for r in rows if r["channel"] == ch]
        cells[ch] = {q: _cell([r.get(q) for r in chrows], q) for q in ("completeness", "timeliness", "correctness")}
        cells[ch]["pipelines"] = len(chrows)
        cells[ch]["status"] = "red" if any(r["status"] == "red" for r in chrows) else ("amber" if any(r["status"] == "amber" for r in chrows) else ("green" if chrows and all(r["status"] == "green" for r in chrows) else "none"))
    open_acc = [r["name"] for r in rows if r.get("closed") == "open" and r["domain"].lower().startswith("acc")]
    return {"business_date": bd, "cells": cells, "pipelines": rows, "date_open": bool(open_acc), "outstanding": open_acc,
            "sources": request.app.state.sources.status(), "alerts_open": len(repo.alerts(open_only=True))}


def _cell(values: list, q: str) -> dict:
    vals = [v for v in values if v]
    bad = {"completeness": ("missing", "partial"), "timeliness": ("late",), "correctness": ("failing",)}[q]
    warn = {"completeness": ("pending",), "timeliness": ("pending",), "correctness": ("warning",)}[q]
    word = "red" if any(v in bad for v in vals) else ("amber" if any(v in warn for v in vals) else ("green" if vals and all(v not in ("unknown",) for v in vals) else "none"))
    return {"status": word, "counts": {v: vals.count(v) for v in sorted(set(vals))}}


@router.get("/pipelines")
def pipelines(request: Request, days: int = Query(14, ge=1, le=120)):
    runs, tasks, tests = repo.recent(days)
    dags = summarise(runs, tasks, tests)
    # per pipeline: the shared dag's summary with the pipeline's own latest verdict on top, and the dag ids the UI needs
    s = conf(request)
    latest_v = {}
    for v in sorted(repo.verdicts(days=days), key=lambda x: (x["business_date"], x.get("computed_at") or datetime.min)):
        latest_v[v.get("pipeline_id") or v["dag_id"]] = v
    pipes = {}
    for p in s.pipelines:
        d = dags.get(p.dag_id) or {}
        v = latest_v.get(p.id)
        if d.get("failed_tasks") and v:
            # a file task that failed in a later run of a shared DAG is not known to be this pipeline's: its registry rows say when it is
            judged = (d.get("run") or {}).get("run_key") == _detail(v).get("run_key")
            own = own_failures(d["failed_tasks"], v)
            d = {**d, "failed_tasks": own if judged or not s.shares_dag(p) else [t for t in own if t.get("map_index") is None or int(t["map_index"]) < 0]}
        pipes[p.id] = {**d, "dag_id": p.dag_id, "transformation_dag_id": p.transformation_dag_id or None, "pipeline_id": p.id,
                       "status": (v["status"] if v else d.get("status")), "verdict": ({k: v.get(k) for k in ("business_date", "status", "completeness", "timeliness", "correctness", "closed", "reason")} if v else None)}
    return {"dags": dags, "pipelines": pipes, "runs": len(runs), "days": days}


@router.get("/history")
def history_(request: Request, days: int = Query(31, ge=1, le=400)):
    runs, tasks, tests = repo.recent(days)
    s = conf(request)
    dags = history(runs, tasks, tests, repo.notes(days=days), repo.verdicts(days=days), pipelines=s.pipelines, tz=s.tz)
    # tag the dates that were corrected: how many corrections, which kinds, which files
    by: dict = {}
    for c in repo.corrections(days=days + 400):
        by.setdefault((c["dag_id"], c["business_date"]), []).append(c)
    dag_of = {p.id: p.dag_id for p in s.pipelines}
    for key, rows in dags.items():
        dag = dag_of.get(key, key)
        for r in rows:
            cs = by.get((dag, r["business_date"])) or []
            r["corrections"] = len(cs)
            r["corrected_files"] = sorted({c["file_name"] for c in cs if c.get("file_name")})
            r["correction_kinds"] = sorted({c["kind"] for c in cs})
    return {"days": days, "dags": dags}


@router.get("/corrections")
def corrections_(days: int = Query(31, ge=1, le=400), dag_id: str | None = None, date: str | None = None):
    """Backfills and corrections seen: which file on which business date changed from what to what, and the reruns."""
    return {"days": days, "corrections": repo.corrections(days, dag_id, date_param(date) if date else None)}


@router.get("/rollups")
def rollups(days: int = Query(31, ge=1, le=400), date: str | None = None):
    return {"days": days, "rollups": repo.rollups(days, date_param(date) if date else None)}


@router.get("/search")
def search(q: str = Query(..., min_length=2, max_length=80), limit: int = Query(50, ge=1, le=200)):
    return repo.search(q, limit)
