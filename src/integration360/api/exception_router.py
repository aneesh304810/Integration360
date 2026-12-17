"""API-5 exception_router: everything held, quarantined, rejected or raised for a
date, in one list with its class; the notes people write against findings
(ST-5); the saved views (ST-4); the alerts (ST-3); the error taxonomy (API-8)."""
from __future__ import annotations

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel

from ..adapters import classify, taxonomy
from ..store import repo
from .deps import conf, date_param, sources

router = APIRouter()


@router.get("/exceptions")
def exceptions(request: Request, date: str | None = None):
    bd = date_param(date)
    s, src = conf(request), sources(request)
    out = []
    if src.control.available:
        for r in src.control.registry(bd):
            if r["status"] in ("QUARANTINED", "FAILED", "ARCHIVE_FAILED"):
                t = classify(r.get("error_code") or "", "loader")
                out.append({"kind": "file", "cls": t["cls"], "dag_id": _dag_for(s, r["file_name"]), "what": r["file_name"], "status": r["status"], "code": r.get("error_code"),
                            "detail": r.get("error_detail"), "count": None, "meaning": t["meaning"], "fix": t["fix"], "business_date": bd})
    if src.hub.available:
        for p in s.pipelines:
            for m in p.staging:
                h = src.hub.held(m, bd)
                if h and h.get("held_rows"):
                    for reason in h.get("reasons") or []:
                        t = classify(reason["code"].split(",")[0], "dq")
                        out.append({"kind": "held_rows", "cls": "hold", "dag_id": p.dag_id, "what": m, "status": "HELD", "code": reason["code"], "detail": None,
                                    "count": reason["count"], "meaning": t["meaning"], "fix": t["fix"], "business_date": bd})
    if src.loaders.available:
        for x in src.loaders.submissions(bd):
            if x.get("rejected"):
                t = classify("REJECTED", "submission")
                out.append({"kind": "submission", "cls": "hold", "dag_id": _loader_dag(s, x["loader"]), "what": x["submission_id"], "status": x["current_status"], "code": "REJECTED",
                            "detail": None, "count": x["rejected"], "meaning": t["meaning"], "fix": t["fix"], "business_date": bd})
    if src.gateway.available:
        for c in src.gateway.calls(bd):
            if c.get("outcome") in ("REJECTED", "DENIED", "ERROR"):
                t = classify(str(c.get("http") or ""), "gateway")
                out.append({"kind": "api_call", "cls": t["cls"], "dag_id": None, "what": c.get("route"), "status": c.get("outcome"), "code": str(c.get("http") or ""),
                            "detail": c.get("response"), "count": None, "meaning": t["meaning"], "fix": t["fix"], "business_date": bd})
    for v in repo.verdicts(business_date=bd):
        for ft in (v.get("detail") or {}).get("failed_tasks") or []:
            t = classify(ft.get("error_code") or "", "loader")
            out.append({"kind": "task", "cls": t["cls"] if ft.get("error_code") else "technical", "dag_id": v["dag_id"], "what": ft.get("task_id"), "status": "FAILED",
                        "code": ft.get("error_code"), "detail": ft.get("error_detail"), "count": None, "meaning": t["meaning"], "fix": t["fix"], "business_date": bd})
    order = {"reject": 0, "technical": 1, "hold": 2, "exception": 3, "unknown": 4}
    out.sort(key=lambda e: (order.get(e["cls"], 9), str(e.get("dag_id") or ""), str(e.get("what") or "")))
    return {"business_date": bd, "exceptions": out, "counts": {c: sum(1 for e in out if e["cls"] == c) for c in ("reject", "hold", "exception", "technical")},
            "notes": [n for n in repo.notes(days=45) if n.get("business_date") == bd]}


def _dag_for(s, file_name):
    return next((p.dag_id for p in s.pipelines if file_name in {i.upper() for i in p.interfaces}), None)


def _loader_dag(s, loader):
    return next((p.dag_id for p in s.pipelines if p.loader and p.loader.upper() == str(loader).upper()), None)


class Note(BaseModel):
    dag_id: str
    finding_key: str | None = None
    business_date: str | None = None
    root_cause: str = ""
    action: str = ""
    author: str = ""


@router.post("/note")
def note(n: Note):
    return {"note_id": repo.add_note(n.dag_id, n.root_cause, n.action, n.author, n.finding_key, n.business_date)}


@router.get("/notes/{dag_id}")
def notes(dag_id: str):
    return {"dag_id": dag_id, "notes": repo.notes(dag_id)}


class View(BaseModel):
    name: str
    query: str
    owner: str = ""


@router.post("/views")
def save_view(v: View):
    return {"view_id": repo.save_view(v.name, v.query, v.owner)}


@router.get("/views")
def views(owner: str | None = None):
    return {"views": repo.views(owner)}


@router.get("/alerts")
def alerts(open_only: bool = True, days: int = Query(31, ge=1, le=400)):
    return {"alerts": repo.alerts(open_only, days)}


@router.get("/taxonomy")
def taxonomy_():
    return {"classes": {"reject": "Reject the file: the file itself cannot be trusted, or the set only means something whole.",
                        "hold": "Hold the row: the row is real but its context is missing; it waits with its reason and replays.",
                        "exception": "Raise the exception: complete, valid and wrong; the platform corrects it and the correction arrives as an amendment.",
                        "technical": "The platform itself failed; nothing is wrong with the data; retry once the cause is cleared."},
            "codes": taxonomy()}


@router.get("/taxonomy/{code}")
def taxonomy_code(code: str, source: str = ""):
    return classify(code, source)
