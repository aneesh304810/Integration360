"""The ingest path: parse, then upsert. Used by the HTTP ingest endpoints (push
mode) and by the pollers (pull mode) alike, so both leave identical rows."""
from __future__ import annotations

from ..store import repo
from . import parse


def ingest_airflow(ev: dict) -> dict:
    rows = parse.airflow_rows(ev)
    repo.save_run(rows["run"])
    n = repo.save_tasks([rows["task"]]) if rows["task"] else 0
    return {"run_key": rows["run"]["run_key"], "tasks": n}


def ingest_dbt(payload: dict) -> dict:
    rows = parse.dbt_rows(payload)
    if not rows["run"].get("business_date"):
        # a node event carries no business date; the run's earlier args event, callback or pull did
        known = repo.get_run(rows["run"]["run_key"])
        if known and known.get("business_date"):
            rows["run"]["business_date"] = known["business_date"]
            for t in rows["tests"]:
                t["business_date"] = known["business_date"]
    repo.save_run(rows["run"])
    n = repo.save_tests(rows["tests"])
    return {"run_key": rows["run"]["run_key"], "tests": n}


def ingest_check(payload: dict) -> dict:
    rows = parse.check_rows(payload)
    repo.save_run(rows["run"])
    n = repo.save_tests(rows["tests"])
    return {"run_key": rows["run"]["run_key"], "tests": n}


def ingest_events(payload, source: str = "hec") -> dict:
    """The listener's write: store every event once, then apply what it is evidence of."""
    from . import events as ev
    pairs = ev.event_rows(payload)
    rows = []
    for row, _ in pairs:
        row["source"] = source
        rows.append(row)
    saved = repo.save_events(rows)
    seen_new = {r["event_id"] for r in rows}
    tasks = tests = 0
    if saved["new"]:
        # apply derived rows only for events that were new, so a replay never double-counts
        new_ids = _new_ids(rows, saved["new"])
        for row, derived in pairs:
            if row["event_id"] not in new_ids:
                continue
            if derived.get("airflow"):
                tasks += ingest_airflow(derived["airflow"])["tasks"]
            if derived.get("dbt"):
                tests += ingest_dbt(derived["dbt"])["tests"]
    return {"received": len(pairs), "new": saved["new"], "duplicates": saved["duplicates"], "tasks": tasks, "tests": tests}


def _new_ids(rows: list[dict], n_new: int) -> set:
    # save_events inserted in order and skipped duplicates; recover which ids were new by asking the store
    ids = [r["event_id"] for r in rows]
    if n_new == len(ids):
        return set(ids)
    from datetime import timedelta
    from ..store import db
    recent = {e["event_id"] for e in repo.events(since=db.now() - timedelta(seconds=5), limit=len(ids) + 50)}
    return {i for i in ids if i in recent}


def replay_events(dag_id: str | None, business_date: str | None, since=None, limit: int = 5000) -> dict:
    """Re-derive task and test rows from the stored events of a window: the event archive is the source of truth."""
    from . import events as ev
    tasks = tests = 0
    rows = repo.events(dag_id=dag_id, business_date=business_date, since=since, limit=limit)
    for r in reversed(rows):
        d = {"event": r["event"], "dag_id": r["dag_id"], "run_id": r["run_id"], "task_id": r["task_id"], "try_number": r["try_number"], "map_index": r["map_index"],
             "status": r["status"], "business_date": r["business_date"], "duration_ms": r["duration_ms"], "detail": r["detail"], "error_code": r["error_code"]}
        derived = ev.derive(d, {**r})
        if derived.get("airflow"):
            tasks += ingest_airflow(derived["airflow"])["tasks"]
        if derived.get("dbt"):
            tests += ingest_dbt(derived["dbt"])["tests"]
    return {"events": len(rows), "tasks": tasks, "tests": tests}
