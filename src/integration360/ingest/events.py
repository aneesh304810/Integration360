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


WRAPPER_KEYS = {"event", "time", "host", "source", "sourcetype", "index", "fields", "kubernetes", "message", "_raw", "@timestamp", "timestamp", "log_type",
                "log_source", "hostname", "openshift", "level", "file", "structured", "_time"}


def unwrap(item) -> dict:
    """HEC format {event: {...}, time, host, source, sourcetype} or a bare event; a string event is a JSON line or a loader EVENT line."""
    if isinstance(item, str):
        parsed = _from_text(item)
        # a line from the archive or Splunk may itself be a collector record: {message, kubernetes, @timestamp, ...}
        if isinstance(parsed, dict) and "event" not in parsed and ("message" in parsed or "_raw" in parsed or "kubernetes" in parsed):
            return unwrap(parsed)
        return parsed
    if not isinstance(item, dict):
        return {}
    # HEC wrapper {event, time, host, source, sourcetype, index, fields}, a Vector record {message, kubernetes, @timestamp, ...}, or a bare event
    if "event" not in item and isinstance(item.get("message") or item.get("_raw"), str):
        item = {**item, "event": item.get("message") or item.get("_raw")}
    ev = item.get("event", item)
    if isinstance(ev, str):
        # a wrapper whose event is a text line, or a bare event whose "event" field is its name
        if set(item) - WRAPPER_KEYS:
            ev = item
        else:
            ev = _from_text(ev)
    if not isinstance(ev, dict):
        return {}
    out = dict(ev)
    if "time" in item and "time" not in out:
        out["time"] = item["time"]
    # the forwarder's fields (pod labels, env) ride beside the event: dag_id, run_id, task_id, try_number, map_index, business_date
    fields = item.get("fields") if isinstance(item.get("fields"), dict) else {}
    kube = item.get("kubernetes") if isinstance(item.get("kubernetes"), dict) else {}
    # the KubernetesExecutor sets dag_id, task_id, run_id, try_number and map_index on its pods as labels and as annotations; a label
    # value is sanitised (a run id gets mangled), the annotation carries the real value. Precedence: the event's own field, then the
    # annotations, then the labels and the forwarder's other fields.
    own = set(out)
    ranked = [(f"annotations.{k}", v) for k, v in (kube.get("annotations") or {}).items()] \
        + [(k, v) for k, v in list(fields.items()) + list(item.items()) if "annotation" in str(k).lower()] \
        + [(f"labels.{k}", v) for k, v in (kube.get("labels") or {}).items()] \
        + [(k, v) for k, v in list(fields.items()) + list(item.items()) if "annotation" not in str(k).lower()]
    for k, v in ranked:
        kk = str(k).lower()
        for short in ("dag_id", "run_id", "task_id", "try_number", "map_index", "business_date", "correlation_id", "target_system"):
            if short in own or short in out or v in (None, ""):
                continue
            if kk == short or kk.endswith("." + short) or kk.endswith("_" + short) or kk.endswith("/" + short):
                out[short] = v
    if "info" in out and "data" in out and isinstance(out.get("info"), dict):
        out = _from_dbt_log(out)
    return out


DBT_STATUS = {"success": "success", "pass": "pass", "fail": "fail", "warn": "warn", "error": "error", "skipped": "skipped", "runtime error": "error"}


def _from_dbt_log(rec: dict) -> dict:
    """dbt --log-format json as it is: NodeFinished becomes a node result; MainReportArgs carries the vars; the rest is kept as a plain event."""
    info, data = rec.get("info") or {}, rec.get("data") or {}
    name = str(info.get("name") or "")
    base = {k: rec[k] for k in ("dag_id", "run_id", "task_id", "try_number", "map_index", "business_date", "correlation_id", "target_system") if k in rec}
    base["ts"] = info.get("ts") or rec.get("time")
    # the dbt run is its own row, keyed by the invocation id; the Airflow run id the pod labels carry is kept beside it
    if info.get("invocation_id"):
        if base.get("run_id") and base["run_id"] != info["invocation_id"]:
            base["airflow_run_id"] = base["run_id"]
        base["run_id"] = info["invocation_id"]
    if name == "NodeFinished":
        node, res = data.get("node_info") or {}, data.get("run_result") or {}
        st = str(res.get("status") or node.get("node_status") or "").lower()
        return {**base, "event": "dbt_node_finish", "unique_id": node.get("unique_id"), "status": DBT_STATUS.get(st, st), "failures": res.get("failures"),
                "execution_time": res.get("execution_time"), "message": res.get("message"), "rows": (res.get("adapter_response") or {}).get("rows_affected"),
                "resource_type": node.get("resource_type"), "event_id": f"dbt-{info.get('invocation_id')}-{node.get('unique_id')}-finish"}
    if name == "MainReportArgs":
        vars_ = ((data.get("args") or {}).get("vars")) or {}
        if isinstance(vars_, str):
            try:
                vars_ = json.loads(vars_)
            except ValueError:
                vars_ = {}
        return {**base, "event": "dbt_run_args", "status": "running", "business_date": base.get("business_date") or vars_.get("business_date"),
                "event_id": f"dbt-{info.get('invocation_id')}-args"}
    if name in ("EndOfRunSummary", "CommandCompleted"):
        ok = data.get("success", True) if name == "CommandCompleted" else not data.get("num_errors")
        return {**base, "event": "dbt_run_end", "status": "success" if ok else "failed", "detail": info.get("msg"), "event_id": f"dbt-{info.get('invocation_id')}-end"}
    return {**base, "event": "dbt_" + (name.lower() or "log"), "status": "", "detail": info.get("msg"), "event_id": f"dbt-{info.get('invocation_id')}-{name}-{info.get('ts')}"}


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
    if name in ("dbt_run_args", "dbt_run_end") and row.get("dag_id") and row.get("run_id"):
        return {"dbt": {"dag_id": row["dag_id"], "run_results": {"metadata": {"invocation_id": row["run_id"]}, "results": []}, "manifest": None,
                        "business_date": row.get("business_date"), "state": "failed" if row.get("status") == "failed" else None}}
    if name in DBT_EVENTS and row.get("dag_id") and row.get("run_id"):
        uid = str(d.get("unique_id") or d.get("node_id") or "")
        if not uid:
            return {}
        res = {"unique_id": uid, "status": str(d.get("status") or "").lower(), "failures": d.get("failures"), "execution_time": d.get("execution_time"),
               "message": row.get("detail"), "adapter_response": {"rows_affected": d.get("rows")} if d.get("rows") is not None else {}}
        return {"dbt": {"dag_id": row["dag_id"], "run_results": {"metadata": {"invocation_id": row["run_id"]}, "results": [res]},
                        "state": "failed" if res["status"] in ("fail", "error") else None,     # one node's success never clears a run's earlier failure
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
