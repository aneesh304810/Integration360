"""Turns what Airflow, dbt and the check engines post (or what the pollers pull)
into rows for i360_run, i360_task and i360_test. Pure: no database, no network.
Every free-text field passes the redactor on the way in."""
from __future__ import annotations

import json
import re
from datetime import datetime

from ..services.redactor import redact

MAX_BAD_ROWS = 50
MAX_BAD_JSON = 20000

LOADER_CODES = ("FILE_NOT_FOUND", "FILE_EMPTY", "HEADER_REQUIRED", "HEADER_COUNT_MISMATCH", "HEADER_COLUMN_MISMATCH", "TRAILER_MISSING",
                "TRAILER_COUNT_INVALID", "TRAILER_COUNT_MISMATCH", "ZERO_ROWS_NOT_ALLOWED", "RAW_COUNT_MISMATCH", "RAW_LOAD_FAILED",
                "ARCHIVE_FAILED", "QUARANTINE_MOVE_FAILED")
ERROR_LINE = re.compile(r"(?:ERROR|CRITICAL|Traceback|Exception|Error:)[^\n]*", re.I)


def ts(v) -> datetime | None:
    if not v:
        return None
    if isinstance(v, datetime):
        return v.replace(tzinfo=None) if v.tzinfo else v
    s = str(v).strip().replace("Z", "+00:00")
    try:
        d = datetime.fromisoformat(s)
        return d.replace(tzinfo=None) if d.tzinfo else d
    except ValueError:
        return None


def bd(v) -> str | None:
    s = str(v or "").strip()
    m = re.match(r"^(\d{4})-?(\d{2})-?(\d{2})", s)
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else None


def clip(s, n: int) -> str:
    s = "" if s is None else str(s)
    return s if len(s) <= n else s[: n - 1] + "\u2026"


def error_code(text: str) -> str:
    s = str(text or "")
    for c in LOADER_CODES:
        if c in s:
            return c
    return ""


def error_line(log_text: str) -> str:
    """The one line of a task log that says what went wrong: the loader's code if present,
    else the last error-looking line, else the last non-empty line. Redacted."""
    s = str(log_text or "")
    for c in LOADER_CODES:
        i = s.find(c)
        if i >= 0:
            end = s.find("\n", i)
            return redact(s[max(0, s.rfind("\n", 0, i) + 1): end if end >= 0 else len(s)].strip())
    hits = ERROR_LINE.findall(s)
    if hits:
        return redact(hits[-1].strip())
    lines = [ln for ln in s.splitlines() if ln.strip()]
    return redact(lines[-1].strip()) if lines else ""


def airflow_rows(ev: dict) -> dict:
    dag = str(ev.get("dag_id") or "").strip()
    run_id = str(ev.get("run_id") or ev.get("dag_run_id") or "").strip()
    if not dag or not run_id:
        raise ValueError("dag_id and run_id are required")
    run_key = f"{dag}:{run_id}"[:200]
    b = bd(ev.get("business_date") or (ev.get("conf") or {}).get("business_date") or ev.get("logical_date") or ev.get("execution_date"))
    kind = str(ev.get("kind") or ("task" if ev.get("task_id") else "run")).lower()
    run_state = (ev.get("run_state") or ev.get("state")) if kind == "run" else ev.get("run_state")
    run = {"run_key": run_key, "dag_id": dag[:200], "run_id": run_id[:200], "business_date": b,
           "state": clip(run_state or "running", 20).lower(), "source": "airflow",
           "started_at": ts(ev.get("run_start_date") or (ev.get("start_date") if kind == "run" else None)),
           "ended_at": ts(ev.get("run_end_date") or (ev.get("end_date") if kind == "run" else None))}
    task = None
    if kind == "task":
        tid = str(ev.get("task_id") or "").strip()
        if not tid:
            raise ValueError("task_id is required for a task event")
        try_no = int(ev.get("try_number") or 1)
        mi = ev.get("map_index")
        err = redact(ev.get("error") or ev.get("exception") or "")
        st, en = ts(ev.get("start_date")), ts(ev.get("end_date"))
        dur = ev.get("duration")
        if dur is None and st and en:
            dur = (en - st).total_seconds()
        task = {"task_key": (f"{run_key}:{tid}:{try_no}" + (f":{mi}" if mi not in (None, -1, "", "-1") else ""))[:300], "run_key": run_key,
                "dag_id": dag[:200], "task_id": tid[:200], "map_index": int(mi) if mi not in (None, "") else None,
                "state": clip(ev.get("state") or "", 20).lower(), "try_number": try_no, "started_at": st, "ended_at": en,
                "duration_s": float(dur) if dur is not None else None, "log_url": clip(ev.get("log_url") or "", 1000),
                "error_code": error_code(err) or clip(ev.get("error_code") or "", 100), "error_detail": err}
    return {"run": run, "task": task}


def _node(manifest: dict | None, uid: str) -> dict:
    n = ((manifest or {}).get("nodes") or {}).get(uid) or ((manifest or {}).get("sources") or {}).get(uid) or {}
    return n if isinstance(n, dict) else {}


def _attached_model(node: dict) -> str:
    att = node.get("attached_node")
    if att:
        return str(att).split(".")[-1]
    for d in ((node.get("depends_on") or {}).get("nodes") or []):
        if str(d).startswith(("model.", "source.")):
            return str(d).split(".")[-1]
    return str(node.get("name") or "")


def dbt_rows(payload: dict) -> dict:
    rr = payload.get("run_results") or {}
    manifest = payload.get("manifest")
    sources = payload.get("sources") or {}
    meta = rr.get("metadata") or {}
    inv = str(payload.get("run_id") or meta.get("invocation_id") or "").strip()
    dag = str(payload.get("dag_id") or "dbt").strip()
    if not inv:
        raise ValueError("run_results.metadata.invocation_id (or run_id) is required")
    run_key = f"{dag}:{inv}"[:200]
    b = bd(payload.get("business_date") or ((rr.get("args") or {}).get("vars") or {}).get("business_date"))
    results = rr.get("results") or []
    states = [str(r.get("status") or "") for r in results]
    state = "failed" if any(s in ("fail", "error", "runtime error") for s in states) else ("success" if results else None)
    if "state" in payload:                       # an event-derived posting says what it knows about the run's state, or None to leave it alone
        state = str(payload["state"]) if payload["state"] else None
    starts = [ts(((r.get("timing") or [{}])[0] or {}).get("started_at")) for r in results]
    starts = [s for s in starts if s]
    run = {"run_key": run_key, "dag_id": dag[:200], "run_id": inv[:200], "business_date": b, "state": state, "source": "dbt",
           "started_at": min(starts) if starts else ts(meta.get("generated_at")), "ended_at": ts(meta.get("generated_at"))}
    tests = []
    for r in results:
        uid = str(r.get("unique_id") or "")
        node = _node(manifest, uid)
        rtype = str(node.get("resource_type") or uid.split(".")[0] or "")
        kind = "dbt_test" if rtype == "test" else "dbt_model"
        tm = node.get("test_metadata") or {}
        name = str(tm.get("name") or node.get("name") or uid.split(".")[-1])
        col = str(node.get("column_name") or (tm.get("kwargs") or {}).get("column_name") or "") or None
        model = _attached_model(node) if rtype == "test" else str(node.get("name") or uid.split(".")[-1])
        status = str(r.get("status") or "").lower()
        failures = r.get("failures")
        exp = ""
        if rtype == "test" and tm:
            kw = {k: v for k, v in (tm.get("kwargs") or {}).items() if k not in ("model", "column_name")}
            exp = f"{name}({col or model}{', ' + json.dumps(kw, default=str)[:200] if kw else ''})"
        tests.append({"test_key": f"{run_key}:{uid}"[:400], "run_key": run_key, "dag_id": dag[:200], "business_date": b, "rule_kind": kind,
                      "node_id": uid[:400], "model_name": clip(model, 200), "test_name": clip(name, 400), "column_name": clip(col, 200) if col else None,
                      "status": clip(status, 20), "failures": int(failures) if isinstance(failures, (int, float)) else None, "total_rows": None,
                      "expected": clip(exp, 400), "observed": clip(f"{failures} failing rows" if failures else "", 400),
                      "threshold": "0" if rtype == "test" else "", "message": redact(r.get("message") or ""),
                      "severity": clip(((node.get("config") or {}).get("severity") or ""), 10).lower(),
                      "execution_s": float(r.get("execution_time")) if r.get("execution_time") is not None else None, "bad_rows_json": None})
    for r in (sources.get("results") or []):
        uid = str(r.get("unique_id") or "")
        crit = r.get("criteria") or {}
        err, warn = crit.get("error_after") or {}, crit.get("warn_after") or {}
        thr = f"error after {err.get('count')} {err.get('period')}" if err.get("count") else (f"warn after {warn.get('count')} {warn.get('period')}" if warn.get("count") else "")
        tests.append({"test_key": f"{run_key}:{uid}:freshness"[:400], "run_key": run_key, "dag_id": dag[:200], "business_date": b, "rule_kind": "dbt_freshness",
                      "node_id": uid[:400], "model_name": clip(uid.split(".")[-1], 200), "test_name": "freshness",
                      "column_name": clip(r.get("loaded_at_field") or "", 200) or None, "status": clip(str(r.get("status") or "").lower(), 20),
                      "failures": None, "total_rows": None, "expected": clip(f"max loaded within {thr}" if thr else "fresh", 400),
                      "observed": clip(f"max_loaded_at {r.get('max_loaded_at')}, age {round(float(r.get('age') or 0) / 3600, 1)} h" if r.get("max_loaded_at") else "no rows", 400),
                      "threshold": clip(thr, 200), "message": "", "severity": "", "execution_s": None, "bad_rows_json": None})
    return {"run": run, "tests": tests}


def check_rows(payload: dict) -> dict:
    engine = str(payload.get("engine") or "check").strip().lower().replace(" ", "_")
    dag = str(payload.get("dag_id") or "").strip()
    run_id = str(payload.get("run_id") or "").strip()
    if not dag or not run_id:
        raise ValueError("dag_id and run_id are required")
    run_key = f"{dag}:{run_id}"[:200]
    b = bd(payload.get("business_date"))
    status = str(payload.get("status") or "").lower()
    rows = payload.get("bad_rows") or []
    rows = rows[:MAX_BAD_ROWS] if isinstance(rows, list) else []
    bad_json = json.dumps(rows, default=str)
    if len(bad_json) > MAX_BAD_JSON:
        bad_json = json.dumps(rows[: max(1, len(rows) // 2)], default=str)[:MAX_BAD_JSON]
    cid = str(payload.get("check_id") or f"{payload.get('dataset') or ''}:{payload.get('rule') or ''}:{payload.get('column') or ''}")
    run = {"run_key": run_key, "dag_id": dag[:200], "run_id": run_id[:200], "business_date": b,
           "state": "failed" if status in ("fail", "failed", "error") else "success", "source": "check",
           "started_at": ts(payload.get("run_ts")), "ended_at": ts(payload.get("run_ts"))}
    test = {"test_key": f"{run_key}:{cid}"[:400], "run_key": run_key, "dag_id": dag[:200], "business_date": b, "rule_kind": clip(engine, 30),
            "node_id": clip(cid, 400), "model_name": clip(payload.get("dataset") or "", 200), "test_name": clip(payload.get("rule") or "", 400),
            "column_name": clip(payload.get("column") or "", 200) or None, "status": clip(status, 20),
            "failures": int(payload["failures"]) if isinstance(payload.get("failures"), (int, float)) else None,
            "total_rows": int(payload["total"]) if isinstance(payload.get("total"), (int, float)) else None,
            "expected": redact(payload.get("expected") or "", 400), "observed": redact(payload.get("observed") or "", 400),
            "threshold": clip(payload.get("threshold") or "", 200), "message": redact(payload.get("message") or ""),
            "severity": clip(payload.get("severity") or "", 10).lower(), "execution_s": None, "bad_rows_json": bad_json if rows else None}
    return {"run": run, "tests": [test]}
