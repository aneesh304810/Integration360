"""SVC-1 correlation: one record per pipeline and business date that joins what
the registry says about the files, what Airflow says about the run, what dbt
and the checks say about the data, and what the outbound registry says about
the submission. The join key is (dag_id, business_date); nothing is joined
across source databases in SQL, only here, in memory."""
from __future__ import annotations

from datetime import datetime, timedelta

from ..config import Pipeline


def latest_run(runs: list[dict], dag_id: str, business_date: str) -> dict | None:
    cands = [r for r in runs if r.get("dag_id") == dag_id and (r.get("business_date") == business_date or (not r.get("business_date") and _date_of(r) == business_date))]
    if not cands:
        return None
    return sorted(cands, key=lambda r: (r.get("received_at") or datetime.min, r.get("started_at") or datetime.min))[-1]


def run_for_files(runs: list[dict], dag_id: str, business_date: str, registry: list[dict], slack_s: int = 600) -> dict | None:
    """The run that loaded this pipeline's files for the date. An ingestion DAG that runs every few minutes and serves every
    pipeline carries no business date of its own: the files it loaded say which date it worked on. So the run is the one whose
    window covers the registry rows' load (or receipt) timestamps; when several do, the one that loaded the most files, then the
    latest. Falls back to the run that names the business date, then to the one started on the date."""
    cands = [r for r in runs if r.get("dag_id") == dag_id and isinstance(r.get("started_at"), datetime)]
    stamps = [ts for row in registry for ts in (row.get("load_start_ts"), row.get("load_end_ts"), row.get("archive_ts"), row.get("validated_ts"), row.get("received_ts")) if isinstance(ts, datetime)]
    if cands and stamps:
        scored = []
        for r in cands:
            st, en = r["started_at"], r.get("ended_at") or (r["started_at"] + timedelta(hours=6))
            lo, hi = st - timedelta(seconds=slack_s), en + timedelta(seconds=slack_s)
            hits = sum(1 for row in registry if any(isinstance(ts, datetime) and lo <= ts <= hi for ts in (row.get("load_start_ts"), row.get("load_end_ts"), row.get("archive_ts"), row.get("validated_ts"))))
            if hits:
                scored.append((hits, r.get("started_at") or datetime.min, r))
        if scored:
            return sorted(scored, key=lambda x: (x[0], x[1]))[-1][2]
    return latest_run(runs, dag_id, business_date)


def _date_of(r: dict) -> str | None:
    st = r.get("started_at")
    return st.date().isoformat() if isinstance(st, datetime) else None


def correlate(p: Pipeline, business_date: str, *, runs: list[dict], tasks: list[dict], tests: list[dict],
              registry: list[dict] | None = None, held: list[dict] | None = None, submissions: list[dict] | None = None,
              boxes: list[dict] | None = None, calls: list[dict] | None = None, dbt_runs: list[dict] | None = None,
              listener: list[dict] | None = None, system_events: list[dict] | None = None, gate: dict | None = None,
              marts: list[dict] | None = None, intermediate: list[dict] | None = None) -> dict:
    # each channel's evidence goes only to pipelines of that channel, and only to the one it names
    reg = [r for r in (registry or []) if p.channel == "file" and str(r.get("file_name") or "").upper() in {i.upper() for i in p.interfaces}]
    dags = {d for d in (p.dag_id, p.transformation_dag_id) if d}
    airflow_runs = [r for r in runs if r.get("source") != "dbt"]
    run = run_for_files(airflow_runs, p.dag_id, business_date, reg) if p.channel == "file" else latest_run(airflow_runs, p.dag_id, business_date)
    tdag = p.transformation_dag_id or p.dag_id
    trun = latest_run(airflow_runs, tdag, business_date) if tdag != p.dag_id else None
    dbt_pool = dbt_runs if dbt_runs is not None else [r for r in runs if r.get("source") == "dbt"]
    dbt = latest_run(dbt_pool, tdag, business_date) or (latest_run(dbt_pool, p.dag_id, business_date) if tdag != p.dag_id else None)
    run_keys = {r["run_key"] for r in (run, trun, dbt) if r}
    my_tasks = [t for t in tasks if t.get("run_key") in run_keys]
    my_tests = [t for t in tests if t.get("run_key") in run_keys or (t.get("dag_id") in dags and t.get("business_date") == business_date)]
    subs = [s for s in (submissions or []) if p.channel == "outbound" and p.loader and str(s.get("loader") or "").upper() == p.loader.upper()]
    bx = [b for b in (boxes or []) if p.channel == "event" and p.topic and str(b.get("topic") or "") == p.topic]
    cl = [c for c in (calls or []) if p.channel == "api" and p.route and _route_match(p.route, str(c.get("route") or ""))]
    lst = [l for l in (listener or []) if p.channel == "event" and p.topic and str(l.get("topic") or "") == p.topic]
    return {"pipeline": p, "business_date": business_date, "run": run, "transformation_run": trun, "dbt_run": dbt, "tasks": my_tasks, "tests": my_tests,
            "registry": reg, "marts": list(marts or []), "intermediate": list(intermediate or []), "held": [h for h in (held or []) if str(h.get("model") or "").lower() in {s.lower() for s in p.staging}],
            "submissions": subs, "boxes": bx, "calls": cl, "listener": lst, "system_events": list(system_events or []), "gate": gate}


def _route_match(pattern: str, route: str) -> bool:
    """/integration/v1/submissions/{id}/status matches /integration/v1/submissions/SUB-1/status."""
    pp, rr = pattern.strip("/").split("/"), route.split("?")[0].strip("/").split("/")
    if len(pp) != len(rr):
        return False
    return all(a == b or (a.startswith("{") and a.endswith("}")) for a, b in zip(pp, rr))
