"""The channel routers: API-3 file_router, API-2 event_router, API-4 loader_router
(outbound) and the API channel. Each reads one source through its adapter and
returns what a person needs to see where a date stands on that channel."""
from __future__ import annotations

from datetime import date as _date, datetime, timezone

from fastapi import APIRouter, HTTPException, Query, Request

from ..adapters import configs_from_contracts, gateway_stats
from ..engine.downstream import for_date
from ..engine.expectations import deadline, expected_interfaces
from ..engine.gate import evaluate as gate_eval
from ..engine.recon_period import date_range, summarize_period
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
        for i in expected_interfaces(p, configs, by):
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
    configs = src.control.configs() if src.control.available else []      # an interface switched off in FILE_SCHEMA_CONFIG is not waited for
    subs = src.loaders.submissions(bd) if src.loaders.available else []
    held = []
    if src.hub.available:
        for p in s.pipelines:
            if dag_id and p.dag_id != dag_id and p.id != dag_id:
                continue
            for m in p.staging:
                held.append(src.hub.held(m, bd))
    out, now = [], datetime.now(timezone.utc).replace(tzinfo=None)
    for p in s.pipelines:
        if dag_id and p.dag_id != dag_id and p.id != dag_id:
            continue
        inter = src.intermediate.counts(p.intermediate, bd) if p.intermediate and src.intermediate.available else None
        marts = src.target.counts(p.marts, bd) if p.marts and src.target.available else None
        ctx = correlate(p, bd, runs=runs, tasks=tasks, tests=tests, registry=registry, held=held, submissions=subs, intermediate=inter, marts=marts, settings=s)
        due = deadline(s, p, bd)
        reached = for_date(ctx, bool(due and now > due))       # None: too early to say
        for r in reconcile({**ctx, "configs": configs}):
            out.append({"pipeline_id": p.id, "dag_id": p.dag_id, **r, "downstream": reached})
    controls = src.control.date_controls(bd, bd) if src.control.available else None
    return {"business_date": bd, "rows": out, "gaps": [r for r in out if r.get("ok") is False],
            "date_control": (controls or {}).get(bd), "date_control_read": controls is not None}


MAX_PERIOD_DAYS = 62


@router.get("/recon/summary")
def recon_summary(request: Request, from_: str | None = Query(None, alias="from"), to: str | None = None, dag_id: str | None = None):
    """The reconciliation over a week or a month: per business date and file pipeline, files arrived against expected, rows
    promised, loaded, held and landed, and the interfaces behind each gap. One query per table for the whole window."""
    s, src = conf(request), sources(request)
    to_bd = date_param(to)
    from_bd = date_param(from_) if from_ else to_bd
    try:
        span = (_date.fromisoformat(to_bd) - _date.fromisoformat(from_bd)).days + 1
    except ValueError:
        raise HTTPException(400, "date must be YYYY-MM-DD")
    if not 1 <= span <= MAX_PERIOD_DAYS:
        raise HTTPException(400, f"the period must run forward and cover at most {MAX_PERIOD_DAYS} days")
    if not src.control.available:
        raise HTTPException(503, f"the control connection is not available: {src.source.reason or 'not configured'}")
    registry = src.control.registry_between(from_bd, to_bd)
    if not registry and src.source.reason:                   # a failed read must not look like a month of missing files
        raise HTTPException(503, f"the file registry could not be read: {src.source.reason}")
    configs = src.control.configs()
    pipes = [p for p in s.pipelines if p.channel == "file" and (not dag_id or dag_id in (p.dag_id, p.id))]
    dates = date_range(from_bd, to_bd)
    models, marts = sorted({m for p in pipes for m in p.staging}), sorted({m for p in pipes for m in p.marts})
    held = {m: src.hub.held_between(m, from_bd, to_bd) for m in models} if src.hub.available else {}
    landed = {m: src.target.counts_between(m, dates) for m in marts} if src.target.available else {}
    ints = sorted({t for p in pipes for t in p.intermediate if "@" not in t})      # the tables that carry the business date
    merged = {t: src.intermediate.counts_between(t, dates) for t in ints} if src.intermediate.available else {}
    out = summarize_period(s, dates, registry, configs, held, landed, datetime.now(timezone.utc).replace(tzinfo=None), pipes, merged)
    controls = src.control.date_controls(from_bd, to_bd)
    for d in out:
        d["date_control"] = (controls or {}).get(d["business_date"])
    return {"from": from_bd, "to": to_bd, "dates": out, "landed_mode": src.target.mode, "date_control_read": controls is not None,
            "source": {"registry": True, "staging": src.hub.available, "target": src.target.available},
            "unreadable": [m for m, v in {**held, **merged, **landed}.items() if v is None]}
