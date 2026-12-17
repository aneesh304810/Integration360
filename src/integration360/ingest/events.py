"""The event listener's parser. The task pods emit one JSON object per event to
stdout (the worker log contract: correlation_id, business_date, target_system,
dag_id, run_id, task_id, try_number, map_index, event, status, duration_ms); the
cluster log collector forwards the stream to the Splunk HTTP Event Collector and,
as a second sink, to this service. The same event can arrive twice (collector
retry, replay from the event archive), so every event gets a stable id and the
store inserts it once.

What one event becomes:
  task_start / task_end / task_failed / task_success / task_retry  -> an i360_task row (and its run)
  dbt_node_finish / node_finished (a dbt JSON log line)            -> an i360_test row (and the dbt run)
  the loader's EVENT lines (files_quarantined, raw_rows_loaded, files_loaded, archive_failed,
  duplicate_file_skipped, unmatched_file_detected, ...)           -> the event row only, with its error code
Everything is kept as an i360_event row. Free text is redacted; unknown fields are dropped."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime

from ..services.redactor import redact
from . import parse

ALLOWED = ("event_id", "correlation_id", "business_date", "target_system", "dag_id", "run_id", "task_id", "try_number", "map_index",
           "event", "status", "duration_ms", "error_code", "detail", "message", "node_id", "unique_id", "failures", "rows", "execution_time", "time", "ts", "timestamp")
TASK_EVENTS = {"task_start": "running", "task_running": "running", "task_end": None, "task_success": "success", "task_failed": "failed",
               "task_retry": "up_for_retry", "task_skipped": "skipped", "task_upstream_failed": "upstream_failed"}
DBT_EVENTS = {"dbt_node_finish", "node_finished", "nodefinished", "dbt_test_result"}
LOADER_EVENTS = {"files_discovered", "unmatched_file_detected", "multiple_active_patterns_match", "invalid_business_date", "files_quarantined",
                 "quarantine_move_failed", "raw_rows_loaded", "files_loaded", "archive_failed", "archive_recovered", "duplicate_file_skipped",
                 "active_or_stale_registry_state", "quarantined_file_reprocessed", "failed_file_reprocessed"}
LOADER_STATUS = {"files_quarantined": "failed", "quarantine_move_failed": "failed", "archive_failed": "warning", "invalid_business_date": "failed",
                 "multiple_active_patterns_match": "failed", "unmatched_file_detected": "warning", "active_or_stale_registry_state": "warning",
                 "raw_rows_loaded": "success", "files_loaded": "success", "archive_recovered": "success", "duplicate_file_skipped": "skipped"}


def _rules():
    from ..config import settings
    try:
        return settings().event_rules or {}
    except Exception:  # noqa: BLE001
        return {}


def loader_events() -> dict:
    """{event name: status} for the loader's own EVENT lines: the rules file's list, else the built-in one."""
    r = _rules().get("loader_events")
    if isinstance(r, dict) and r:
        return {str(k): (str(v) if v else "") for k, v in r.items()}
    return {e: LOADER_STATUS.get(e, "") for e in LOADER_EVENTS}


def unwrap(item) -> dict:
    """HEC format {event: {...}, time, host, source, sourcetype} or a bare event; a string event is a JSON line or a loader EVENT line."""
    if isinstance(item, str):
        return _from_text(item)
    if not isinstance(item, dict):
        return {}
    ev = item.get("event", item)
    if isinstance(ev, str):
        # HEC wrapper whose event is a text line, or a bare event whose "event" field is its name
        if set(item) - {"event", "time", "host", "source", "sourcetype", "index", "fields"}:
            ev = item
        else:
            ev = _from_text(ev)
    if not isinstance(ev, dict):
        return {}
    out = dict(ev)
    if "time" in item and "time" not in out:
        out["time"] = item["time"]
    return out


def _from_text(line: str) -> dict:
    s = line.strip()
    if s.startswith("{"):
        try:
            d = json.loads(s)
            return d if isinstance(d, dict) else {}
        except ValueError:
            return {}
    # the loader's own lines: "EVENT files_quarantined id=103 error_code=TRAILER_COUNT_MISMATCH" / "ERROR invalid_business_date file=..."
    parts = s.split()
    if len(parts) >= 2 and parts[0] in ("EVENT", "ERROR") and parts[1] in loader_events():
        d = {"event": parts[1], "detail": s}
        for tok in parts[2:]:
            if "=" in tok:
                k, v = tok.split("=", 1)
                if k in ("id", "error_code", "rows", "count", "retry", "file"):
                    d[k] = v
        return d
    return {}


def event_time(d: dict) -> datetime | None:
    t = d.get("ts") or d.get("timestamp") or d.get("time")
    if isinstance(t, (int, float)):
        try:
            return datetime.utcfromtimestamp(float(t))
        except (OverflowError, ValueError):
            return None
    return parse.ts(t)


def stable_id(d: dict, when: datetime | None) -> str:
    if d.get("event_id"):
        return str(d["event_id"])[:80]
    basis = "|".join(str(d.get(k) or "") for k in ("dag_id", "run_id", "task_id", "try_number", "map_index", "event", "status", "node_id", "unique_id", "id")) \
        + "|" + (when.isoformat() if when else "")
    return "sha-" + hashlib.sha256(basis.encode()).hexdigest()[:40]


def event_row(d: dict, source: str = "hec") -> dict | None:
    name = str(d.get("event") or d.get("event_type") or d.get("name") or "").strip().lower()
    if not name:
        return None
    when = event_time(d)
    mi = d.get("map_index")
    try_no = d.get("try_number")
    detail = d.get("detail") or d.get("message") or d.get("msg") or ""
    code = str(d.get("error_code") or "").upper() or parse.error_code(str(detail))
    status = str(d.get("status") or "").lower() or loader_events().get(name) or (TASK_EVENTS.get(name) or "")
    return {"event_id": stable_id(d, when), "event_ts": when, "source": source, "correlation_id": parse.clip(d.get("correlation_id") or "", 120) or None,
            "business_date": parse.bd(d.get("business_date")), "target_system": parse.clip(d.get("target_system") or "", 60) or None,
            "dag_id": parse.clip(d.get("dag_id") or "", 200) or None, "run_id": parse.clip(d.get("run_id") or "", 200) or None,
            "task_id": parse.clip(d.get("task_id") or "", 200) or None,
            "try_number": int(try_no) if str(try_no or "").lstrip("-").isdigit() else None,
            "map_index": int(mi) if str(mi or "").lstrip("-").isdigit() else None,
            "event": name[:60], "status": status[:20] or None,
            "duration_ms": int(d["duration_ms"]) if str(d.get("duration_ms") or "").isdigit() else None,
            "error_code": code[:100] or None, "detail": redact(str(detail), 1000) or None}


def derive(d: dict, row: dict) -> dict:
    """What else the event is evidence of: a task row, or a dbt test row. Empty when it is only an event."""
    name = row["event"]
    if name in TASK_EVENTS and row.get("dag_id") and row.get("run_id") and row.get("task_id"):
        state = TASK_EVENTS[name] or row.get("status") or "success"
        ev = {"kind": "task", "dag_id": row["dag_id"], "run_id": row["run_id"], "task_id": row["task_id"], "state": state,
              "try_number": row.get("try_number") or 1, "map_index": row.get("map_index") if row.get("map_index") is not None else -1,
              "business_date": row.get("business_date"), "error": row.get("detail") if state in ("failed", "up_for_retry") else None,
              "run_state": "failed" if state == "failed" else ("running" if state in ("running", "up_for_retry") else None)}
        if name == "task_start":
            ev["start_date"] = row["event_ts"].isoformat() if row.get("event_ts") else None
        else:
            ev["end_date"] = row["event_ts"].isoformat() if row.get("event_ts") else None
            if row.get("duration_ms") is not None:
                ev["duration"] = row["duration_ms"] / 1000.0
        return {"airflow": ev}
    if name in DBT_EVENTS and row.get("dag_id") and row.get("run_id"):
        uid = str(d.get("unique_id") or d.get("node_id") or "")
        if not uid:
            return {}
        res = {"unique_id": uid, "status": str(d.get("status") or "").lower(), "failures": d.get("failures"), "execution_time": d.get("execution_time"),
               "message": row.get("detail"), "adapter_response": {"rows_affected": d.get("rows")} if d.get("rows") is not None else {}}
        return {"dbt": {"dag_id": row["dag_id"], "run_results": {"metadata": {"invocation_id": row["run_id"]}, "results": [res]},
                        "manifest": {"nodes": {uid: {"resource_type": "test" if uid.startswith("test.") else "model", "name": uid.split(".")[-1],
                                                     "column_name": d.get("column_name"), "test_metadata": {"name": str(d.get("test_name") or uid.split(".")[-1].split("_")[0])}}}},
                        "business_date": row.get("business_date")}}
    return {}


def event_rows(payload) -> list[tuple[dict, dict]]:
    """Accepts a JSON array, a {events: [...]} object, one HEC object, or NDJSON text. Returns (row, derived) pairs."""
    items: list
    if isinstance(payload, (bytes, str)):
        text = payload.decode() if isinstance(payload, bytes) else payload
        text = text.strip()
        if text.startswith("["):
            items = json.loads(text)
        elif text.startswith("{") and "\n" not in text.strip("{}"):
            try:
                items = [json.loads(text)]
            except ValueError:
                items = [ln for ln in text.splitlines() if ln.strip()]
        else:
            items = []
            for ln in text.splitlines():
                ln = ln.strip()
                if not ln:
                    continue
                try:
                    items.append(json.loads(ln))
                except ValueError:
                    items.append(ln)
    elif isinstance(payload, dict) and isinstance(payload.get("events"), list):
        items = payload["events"]
    elif isinstance(payload, dict):
        items = [payload]
    else:
        items = list(payload or [])
    out = []
    for it in items:
        d = unwrap(it)
        if not d:
            continue
        row = event_row(d)
        if row:
            out.append((row, derive(d, row)))
    return out
