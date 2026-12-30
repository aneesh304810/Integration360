"""Data point time travel: what the hub held for one business record, version by version. Values are read live and never
kept; every lookup is written down (who, which key, when, allowed or not). The route is gated: a host application sets
app.state.value_guard (a callable taking the request and returning the user, or raising); standalone, the admin token."""
from __future__ import annotations

import os

from fastapi import APIRouter, HTTPException, Request

from ..config import settings
from ..adapters.datapoint_reader import DatapointError
from ..store import repo

router = APIRouter(tags=["datapoint"])


def _user(request: Request) -> str:
    guard = getattr(request.app.state, "value_guard", None)
    if guard is not None:
        u = guard(request)
        return str((u or {}).get("user_id") or (u or {}).get("display_name") or "host-user") if isinstance(u, dict) else str(u or "host-user")
    tok = settings().__dict__.get("admin_token") or os.environ.get("I360_ADMIN_TOKEN", "")
    auth = request.headers.get("authorization", "")
    if not tok or auth != f"Bearer {tok}":
        raise HTTPException(403, "data point values are gated: the host's Data point values permission, or the admin token when standalone")
    return "admin-token"


def _reader(request: Request):
    src = getattr(request.app.state, "sources", None)
    rdr = getattr(src, "datapoint", None)
    if rdr is None:
        raise HTTPException(503, "data point reader not built")
    return rdr


def _client(request: Request) -> str:
    return (request.client.host if request.client else "") or ""


@router.get("/datapoint/datasets")
def datasets(request: Request):
    """The datasets without values: what can be searched and shown, where versions come from, and whether the hub answers.
    Not gated: it carries no business value."""
    rdr = _reader(request)
    gated = getattr(request.app.state, "value_guard", None) is not None
    return {"available": rdr.available, "reason": rdr.reason, "datasets": rdr.describe(),
            "gate": "host permission" if gated else "admin token", "kept": "lookups only; values are never stored"}


@router.get("/datapoint/search")
def search(request: Request, dataset: str, business_date: str | None = None, limit: int = 50):
    """Rows matching the key or search columns given as query parameters (ACCOUNT_NUMBER=…, INSTRUMENT_ID=…). Keys only."""
    rdr = _reader(request)
    d = rdr.dataset(dataset)
    if d is None:
        raise HTTPException(404, f"dataset {dataset} is not configured")
    terms = {k.upper(): v for k, v in request.query_params.items() if k.upper() in set(d.key) | set(d.search) and str(v or "").strip()}
    if not terms:
        raise HTTPException(400, "give at least one of " + ", ".join(list(d.key) + list(d.search)))
    try:
        user = _user(request)
    except HTTPException as e:
        repo.record_lookup("anonymous", dataset, business_date, ";".join(f"{k}={v}" for k, v in terms.items()), "", None, "denied", _client(request))
        raise e
    if not rdr.available:
        repo.record_lookup(user, dataset, business_date, ";".join(f"{k}={v}" for k, v in terms.items()), "", None, "unavailable", _client(request))
        raise HTTPException(503, rdr.reason or "the hub does not answer")
    try:
        rows = rdr.search(d, terms, business_date, limit)
    except DatapointError as e:
        repo.record_lookup(user, dataset, business_date, ";".join(f"{k}={v}" for k, v in terms.items()), "", None, "unavailable", _client(request))
        raise HTTPException(502, str(e)) from e
    repo.record_lookup(user, dataset, business_date, ";".join(f"{k}={v}" for k, v in terms.items()), "search", len(rows), "allowed", _client(request))
    return {"dataset": d.id, "business_date": business_date, "rows": rows, "key": d.key, "search": d.search}


@router.get("/datapoint/versions")
def versions(request: Request, dataset: str, business_date: str):
    """Every version the hub held of one key on the business date, oldest first, what changed between them, and the row now.
    The key columns come as query parameters named after the columns."""
    rdr = _reader(request)
    d = rdr.dataset(dataset)
    if d is None:
        raise HTTPException(404, f"dataset {dataset} is not configured")
    key = {c: request.query_params.get(c) or request.query_params.get(c.lower()) for c in d.key}
    key_text = ";".join(f"{c}={key.get(c) or ''}" for c in d.key)
    try:
        user = _user(request)
    except HTTPException as e:
        repo.record_lookup("anonymous", dataset, business_date, key_text, "", None, "denied", _client(request))
        raise e
    if not rdr.available:
        repo.record_lookup(user, dataset, business_date, key_text, "", None, "unavailable", _client(request))
        raise HTTPException(503, rdr.reason or "the hub does not answer")
    try:
        bf = repo.backfill_dates(next((p.dag_id for p in settings().pipelines if p.id == d.pipeline), None), [business_date])
        out = rdr.versions(d, key, business_date, backfill_dates=bf)
    except DatapointError as e:
        repo.record_lookup(user, dataset, business_date, key_text, "", None, "unavailable", _client(request))
        raise HTTPException(502, str(e)) from e
    tables = ",".join(s["table"] for s in out["sources"])
    repo.record_lookup(user, dataset, business_date, key_text, tables, len(out["versions"]), "allowed", _client(request))
    out["tz"] = settings().timezone
    return out


@router.get("/datapoint/history")
def history(request: Request, dataset: str, limit: int = 120):
    """One key across every business date the hub holds it on: delivered, corrected, the values then and now. The frame
    for picking a date; the versions call tells one date's story. Gated and written down like the values."""
    rdr = _reader(request)
    d = rdr.dataset(dataset)
    if d is None:
        raise HTTPException(404, f"dataset {dataset} is not configured")
    key = {c: request.query_params.get(c) or request.query_params.get(c.lower()) for c in d.key}
    key_text = ";".join(f"{c}={key.get(c) or ''}" for c in d.key)
    try:
        user = _user(request)
    except HTTPException as e:
        repo.record_lookup("anonymous", dataset, None, key_text, "", None, "denied", _client(request))
        raise e
    if not rdr.available:
        repo.record_lookup(user, dataset, None, key_text, "", None, "unavailable", _client(request))
        raise HTTPException(503, rdr.reason or "the hub does not answer")
    try:
        out = rdr.history(d, key, limit)
    except DatapointError as e:
        repo.record_lookup(user, dataset, None, key_text, "", None, "unavailable", _client(request))
        raise HTTPException(502, str(e)) from e
    tables = ",".join(s["table"] for s in out["sources"])
    repo.record_lookup(user, dataset, None, key_text, tables, len(out["dates"]), "allowed", _client(request))
    out["tz"] = settings().timezone
    return out


@router.get("/datapoint/changed")
def changed(request: Request, dataset: str, business_date: str, scope: str = "delivered", limit: int = 200):
    """The records a change file moved: scope delivered, the change files of the business date against what the hub held
    before; scope record, the records of the business date that later files corrected. Gated and written down."""
    rdr = _reader(request)
    d = rdr.dataset(dataset)
    if d is None:
        raise HTTPException(404, f"dataset {dataset} is not configured")
    what = f"changed:{scope}"
    try:
        user = _user(request)
    except HTTPException as e:
        repo.record_lookup("anonymous", dataset, business_date, what, "", None, "denied", _client(request))
        raise e
    if not rdr.available:
        repo.record_lookup(user, dataset, business_date, what, "", None, "unavailable", _client(request))
        raise HTTPException(503, rdr.reason or "the hub does not answer")
    try:
        out = rdr.changed(d, business_date, scope, limit)
    except DatapointError as e:
        repo.record_lookup(user, dataset, business_date, what, "", None, "unavailable", _client(request))
        raise HTTPException(502, str(e)) from e
    tables = ",".join(s["table"] for s in out["sources"])
    repo.record_lookup(user, dataset, business_date, what, tables, len(out["rows"]), "allowed", _client(request))
    out["tz"] = settings().timezone
    return out


@router.get("/datapoint/lookups")
def lookups(request: Request, days: int = 31, user_id: str | None = None):
    """The audit: who looked at which key, when, and whether it was allowed. Gated like the values."""
    _user(request)
    return {"days": days, "lookups": repo.lookups(days, user_id)}
