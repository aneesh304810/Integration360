"""The channel routers: API-3 file_router, API-2 event_router, API-4 loader_router
(outbound) and the API channel. Each reads one source through its adapter and
returns what a person needs to see where a date stands on that channel."""
from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Request

from ..adapters import configs_from_contracts, gateway_stats
from ..engine.expectations import expected_interfaces
from ..engine.gate import evaluate as gate_eval
from ..engine.reconciler import reconcile
from ..services.correlation import correlate
from ..store import repo
from .deps import conf, date_param, sources

router = APIRouter()


@router.get("/files")
def files(request: Request, date: str | None = None):
    """Every expected interface for the date with its registry row, and the files the registry has that nobody expected."""
    bd = date_param(date)
    s, src = conf(request), sources(request)
    configs = src.control.configs() if src.control.available else []
    if not configs and src.registry.available:
        configs = configs_from_contracts(src.registry.contracts())
    reg = src.control.registry(bd) if src.control.available else []
    by = {r["file_name"]: r for r in reg}
    out, seen = [], set()
    for p in s.pipelines:
        if p.channel != "file":
            continue
        for i in expected_interfaces(p, configs):
            seen.add(i)
            r = by.get(i)
            out.append({"interface": i, "pipeline_id": p.id, "dag_id": p.dag_id, "pipeline": p.name, "domain": p.domain, "sla": p.sla, "expected": True,
                        **(r or {"status": "ABSENT", "file_registry_id": None, "src_file_name": None, "trailer_row_count": None, "raw_row_count": None, "error_code": None, "error_detail": None})})
    for r in reg:
        if r["file_name"] not in seen:
            out.append({"interface": r["file_name"], "pipeline_id": None, "dag_id": None, "pipeline": None, "domain": None, "sla": None, "expected": False, **r})
    landing = src.landing.files() if src.landing.available else None
    return {"business_date": bd, "files": out, "landing": landing, "source": {"registry": src.control.available, "landing": src.landing.available},
            "counts": {"expected": len(seen), "archived": sum(1 for f in out if f.get("status") == "ARCHIVED"), "quarantined": sum(1 for f in out if f.get("status") == "QUARANTINED"),
                       "failed": sum(1 for f in out if f.get("status") in ("FAILED", "ARCHIVE_FAILED")), "absent": sum(1 for f in out if f.get("status") == "ABSENT")}}


@router.get("/events")
def events(request: Request, date: str | None = None):
    bd = date_param(date)
    s, src = conf(request), sources(request)
    boxes = src.events.boxes(bd) if src.events.available else []
    topics = {}
    for b in boxes:
        t = topics.setdefault(b["topic"], {"topic": b["topic"], "boxes": 0, "closed": 0, "open": 0, "events": 0, "gaps": 0, "partitions": set(), "longest_open_min": 0})
        t["boxes"] += 1
        t["closed" if b["status"] in ("CLOSED", "LOADED") else "open"] += 1
        t["events"] += int(b.get("events") or 0)
        t["gaps"] += int(b.get("gaps") or 0)
        t["partitions"].add(b.get("partition"))
        t["longest_open_min"] = max(t["longest_open_min"], int(b.get("open_minutes") or 0))
    for t in topics.values():
        t["partitions"] = len(t["partitions"])
    pipes = [{"pipeline_id": p.id, "dag_id": p.dag_id, "name": p.name, "topic": p.topic, "domain": p.domain} for p in s.pipelines if p.channel == "event"]
    parts = src.events.listener(None, s.listener_stall_minutes) if src.events.available else []
    sys_events = src.events.system_events(bd) if src.events.available else []
    configs = src.control.configs() if src.control.available else []
    registry = src.control.registry(bd) if src.control.available else []
    gate = gate_eval(s, bd, boxes, sys_events, configs, registry, src.control.date_control(bd) if src.control.available else None)
    for t in topics.values():
        mine = [l for l in parts if l["topic"] == t["topic"]]
        t["lag"] = sum(int(l.get("lag") or 0) for l in mine)
        t["stalled"] = sum(1 for l in mine if l.get("stalled"))
    return {"business_date": bd, "topics": list(topics.values()), "boxes": boxes, "pipelines": pipes, "listener": parts, "system_events": sys_events, "gate": gate,
            "source": {"micro_batch": src.events.available, "event_offset": src.events.available}}


@router.get("/outbound")
def outbound(request: Request, date: str | None = None):
    bd = date_param(date)
    s, src = conf(request), sources(request)
    subs = src.loaders.submissions(bd) if src.loaders.available else []
    by_loader = {}
    for x in subs:
        b = by_loader.setdefault(x["loader"], {"loader": x["loader"], "submissions": 0, "terminal": 0, "open": 0, "rows_sent": 0, "accepted": 0, "rejected": 0, "oldest_open_min": 0})
        b["submissions"] += 1
        b["terminal" if x["terminal"] else "open"] += 1
        b["rows_sent"] += int(x.get("rows_sent") or 0)
        b["accepted"] += int(x.get("accepted") or 0)
        b["rejected"] += int(x.get("rejected") or 0)
        if not x["terminal"]:
            b["oldest_open_min"] = max(b["oldest_open_min"], int(x.get("age_min") or 0))
    pipes = [{"pipeline_id": p.id, "dag_id": p.dag_id, "name": p.name, "loader": p.loader, "domain": p.domain, "sla": p.sla} for p in s.pipelines if p.channel == "outbound"]
    return {"business_date": bd, "loaders": list(by_loader.values()), "submissions": subs, "pipelines": pipes, "source": {"submission_registry": src.loaders.available}}


@router.get("/api-calls")
def api_calls(request: Request, date: str | None = None, route: str | None = None, outcome: str | None = None, limit: int = 200):
    bd = date_param(date)
    src = sources(request)
    calls = src.gateway.calls(bd, route) if src.gateway.available else []
    st = gateway_stats(calls)
    if outcome:
        calls = [c for c in calls if c.get("outcome") == outcome.upper()]
    calls.sort(key=lambda c: (c.get("time") or datetime.min))
    return {"business_date": bd, "stats": st, "calls": calls[-limit:], "source": {"gateway": src.gateway.available, "reason": src.gateway.reason}}


@router.get("/rules")
def rules(request: Request, date: str | None = None, dag_id: str | None = None):
    """The transformation rules reconciled for the date: per pipeline and model, each derived column with its rule, the test
    that guards it and its result, the rows held on it, and the rows through the stages."""
    from ..engine.rules_recon import rules_for
    return rules_for(conf(request), sources(request), date_param(date), dag_id)


@router.get("/recon")
def recon(request: Request, date: str | None = None, dag_id: str | None = None):
    """Promised against loaded against passed, per interface, from the live sources for the date."""
    bd = date_param(date)
    s, src = conf(request), sources(request)
    runs, tasks, tests = repo.recent(3)
    registry = src.control.registry(bd) if src.control.available else []
    subs = src.loaders.submissions(bd) if src.loaders.available else []
    held = []
    if src.hub.available:
        for p in s.pipelines:
            if dag_id and p.dag_id != dag_id and p.id != dag_id:
                continue
            for m in p.staging:
                held.append(src.hub.held(m, bd))
    out = []
    for p in s.pipelines:
        if dag_id and p.dag_id != dag_id and p.id != dag_id:
            continue
        inter = src.intermediate.counts(p.intermediate, bd) if p.intermediate and src.intermediate.available else None
        marts = src.target.counts(p.marts, bd) if p.marts and src.target.available else None
        ctx = correlate(p, bd, runs=runs, tasks=tasks, tests=tests, registry=registry, held=held, submissions=subs, intermediate=inter, marts=marts)
        for r in reconcile(ctx):
            out.append({"pipeline_id": p.id, "dag_id": p.dag_id, **r})
    return {"business_date": bd, "rows": out, "gaps": [r for r in out if r.get("ok") is False]}
