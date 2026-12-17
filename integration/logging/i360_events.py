"""The worker log contract, as a library the task pods can import.

Every Airflow task container and dbt runner writes one JSON object per event to
stdout. The cluster log collector forwards stdout to the Splunk HTTP Event
Collector and, as a second sink, to Integration 360's collector endpoint
(/services/collector/event, same wire format). Nothing else is needed on the
pod: no network call from the task, no token in the task.

Allowlisted fields only. No client record, no SQL text, no secret, no hostname
ever goes into an event: the detail line passes the service's redactor on
arrival, but the contract is that it never needs to.

    from i360_events import emit, task_started, task_finished, loader_event
    task_started(dag_id, run_id, task_id, try_number, map_index, business_date, correlation_id)
    ...
    task_finished(..., status="failed", duration_ms=121000, detail="EVENT files_quarantined id=103 error_code=TRAILER_COUNT_MISMATCH")

The loader's own print lines ("EVENT files_quarantined id=103 error_code=...") are
also understood by the service as they are, so an unchanged loader is observable
the moment its stdout is forwarded.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time
import uuid

FIELDS = ("event_id", "ts", "correlation_id", "business_date", "target_system", "dag_id", "run_id", "task_id", "try_number", "map_index",
          "event", "status", "duration_ms", "error_code", "detail", "unique_id", "failures", "rows", "column_name", "test_name")


def new_correlation_id(dag_id: str, run_id: str, business_date: str | None = None) -> str:
    """One id per DAG run that every task, dbt node and loader line of the run carries."""
    return "corr-" + hashlib.sha256(f"{dag_id}|{run_id}|{business_date or ''}".encode()).hexdigest()[:20]


def emit(event: str, **fields) -> dict:
    d = {"event": event, "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "event_id": f"ev-{uuid.uuid4().hex[:24]}"}
    d.update({k: v for k, v in fields.items() if k in FIELDS and v is not None})
    d.setdefault("target_system", os.environ.get("I360_TARGET_SYSTEM", "oracle-raw"))
    sys.stdout.write(json.dumps(d, default=str) + "\n")
    sys.stdout.flush()
    return d


def task_started(dag_id, run_id, task_id, try_number=1, map_index=-1, business_date=None, correlation_id=None):
    return emit("task_start", dag_id=dag_id, run_id=run_id, task_id=task_id, try_number=try_number, map_index=map_index, business_date=business_date,
                correlation_id=correlation_id or new_correlation_id(dag_id, run_id, business_date), status="running")


def task_finished(dag_id, run_id, task_id, status, try_number=1, map_index=-1, business_date=None, correlation_id=None, duration_ms=None, detail=None, error_code=None):
    name = {"success": "task_success", "failed": "task_failed", "up_for_retry": "task_retry", "skipped": "task_skipped"}.get(status, "task_end")
    return emit(name, dag_id=dag_id, run_id=run_id, task_id=task_id, try_number=try_number, map_index=map_index, business_date=business_date,
                correlation_id=correlation_id or new_correlation_id(dag_id, run_id, business_date), status=status, duration_ms=duration_ms,
                detail=(detail or "")[:1000] or None, error_code=error_code)


def loader_event(name, dag_id=None, run_id=None, task_id=None, business_date=None, correlation_id=None, **kw):
    """files_quarantined, raw_rows_loaded, files_loaded, archive_failed, duplicate_file_skipped, unmatched_file_detected, ..."""
    return emit(name, dag_id=dag_id, run_id=run_id, task_id=task_id, business_date=business_date, correlation_id=correlation_id,
                error_code=kw.get("error_code"), rows=kw.get("rows"), detail=kw.get("detail"))


def dbt_node(dag_id, run_id, unique_id, status, business_date=None, correlation_id=None, failures=None, rows=None, execution_time=None, column_name=None, test_name=None, message=None):
    """One line per dbt node result; the service makes an i360_test row of it. Call from the dbt JSON log (dbt --log-format json) relay."""
    return emit("dbt_node_finish", dag_id=dag_id, run_id=run_id, unique_id=unique_id, status=status, business_date=business_date, correlation_id=correlation_id,
                failures=failures, rows=rows, column_name=column_name, test_name=test_name, detail=(message or "")[:1000] or None)


def relay_dbt_json_log(stream, dag_id, run_id, business_date=None, correlation_id=None):
    """Read dbt's --log-format json stream and emit one contract event per NodeFinished. Everything else is passed through untouched."""
    for line in stream:
        try:
            rec = json.loads(line)
        except ValueError:
            sys.stdout.write(line)
            continue
        info, data = rec.get("info") or {}, rec.get("data") or {}
        if info.get("name") == "NodeFinished":
            node, res = data.get("node_info") or {}, data.get("run_result") or {}
            dbt_node(dag_id, run_id, node.get("unique_id"), res.get("status"), business_date, correlation_id, failures=res.get("failures"),
                     execution_time=res.get("execution_time"), message=res.get("message"))
        else:
            sys.stdout.write(line)
