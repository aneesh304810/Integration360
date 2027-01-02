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


def run_named(runs: list[dict], run_id, dag_id: str | None = None) -> dict | None:
    """The run DATE_CONTROL names for the date (INGESTION_DAG_RUN_ID, TRANSFORMATION_DAG_RUN_ID): the hub's own statement of
    which run worked the date, so it wins over any guess from timestamps. The dag id narrows when several DAGs share a run id."""
    rid = str(run_id or "").strip()
    if not rid:
        return None
    cands = [r for r in runs if str(r.get("run_id") or "") == rid or str(r.get("run_key") or "").endswith(":" + rid)]
    if dag_id:
        cands = [r for r in cands if r.get("dag_id") == dag_id] or cands
    if not cands:
        return None
    return sorted(cands, key=lambda r: (r.get("received_at") or datetime.min, r.get("started_at") or datetime.min))[-1]


FAILED_STATES = ("failed", "up_for_retry")


def set_aside(p: Pipeline, tasks: list[dict], run: dict | None, registry: list[dict], settings) -> list[dict]:
    """The failed tasks that say nothing about this pipeline's data, each with `why`:
    side        a task that builds no data (rules.yml transformation.side_tasks);
    summary     a task that repeats the run's failures (ingestion.summary_tasks): the file or step it repeats is judged itself;
    other_file  on an ingestion DAG several pipelines share, a mapped per-file task when every file this pipeline received is
                ARCHIVED: the file that failed is another pipeline's. A file of its own that failed has a registry row that
                says so, and one that never got a row is reported as not arrived."""
    if settings is None:
        return []
    other = p.channel == "file" and settings.shares_dag(p) and bool(registry) and all(str(r.get("status") or "").upper() == "ARCHIVED" for r in registry)
    out = []
    for t in tasks:
        if str(t.get("state")) not in FAILED_STATES:
            continue
        mapped = t.get("map_index") is not None and int(t["map_index"]) >= 0
        why = "side" if t.get("task_id") in settings.side_tasks else "summary" if t.get("task_id") in settings.summary_tasks else "other_file" if other and mapped and run and t.get("run_key") == run.get("run_key") else None
        if why:
            out.append({**t, "why": why})
    return out


def _own_state(run: dict | None, tasks: list[dict], aside: list[dict]) -> dict | None:
    """The run as this pipeline sees it: one that failed only through tasks set aside succeeded for its data."""
    if not run or run.get("state") != "failed":
        return run
    failed = [t for t in tasks if t.get("run_key") == run.get("run_key") and str(t.get("state")) in FAILED_STATES]
    mine = len(failed) - sum(1 for t in aside if t.get("run_key") == run.get("run_key"))
    return {**run, "state": "success", "run_state": "failed"} if failed and not mine else run


def _date_of(r: dict) -> str | None:
    st = r.get("started_at")
    return st.date().isoformat() if isinstance(st, datetime) else None


def correlate(p: Pipeline, business_date: str, *, runs: list[dict], tasks: list[dict], tests: list[dict],
              registry: list[dict] | None = None, held: list[dict] | None = None, submissions: list[dict] | None = None,
              boxes: list[dict] | None = None, calls: list[dict] | None = None, dbt_runs: list[dict] | None = None,
              listener: list[dict] | None = None, system_events: list[dict] | None = None, gate: dict | None = None,
              marts: list[dict] | None = None, intermediate: list[dict] | None = None, settings=None) -> dict:
    # each channel's evidence goes only to pipelines of that channel, and only to the one it names
    reg = [r for r in (registry or []) if p.channel == "file" and str(r.get("file_name") or "").upper() in {i.upper() for i in p.interfaces}]
    dags = {d for d in (p.dag_id, p.transformation_dag_id) if d}
    airflow_runs = [r for r in runs if r.get("source") != "dbt"]
    # DATE_CONTROL names the date's runs; when it does, that is the answer. Otherwise the files' load timestamps, then the date.
    dc = ((gate or {}).get("date_control_detail") or {})
    run = (run_named(airflow_runs, dc.get("ingestion_run_id"), p.dag_id)
           or (run_for_files(airflow_runs, p.dag_id, business_date, reg) if p.channel == "file" else latest_run(airflow_runs, p.dag_id, business_date)))
    tdag = p.transformation_dag_id or p.dag_id
    trun = (run_named(airflow_runs, dc.get("transformation_run_id"), tdag) or latest_run(airflow_runs, tdag, business_date)) if tdag != p.dag_id else None
    dbt_pool = dbt_runs if dbt_runs is not None else [r for r in runs if r.get("source") == "dbt"]
    dbt = latest_run(dbt_pool, tdag, business_date) or (latest_run(dbt_pool, p.dag_id, business_date) if tdag != p.dag_id else None)
    run_keys = {r["run_key"] for r in (run, trun, dbt) if r}
    my_tasks = [t for t in tasks if t.get("run_key") in run_keys]
    aside = set_aside(p, my_tasks, run, reg, settings)
    run, trun = _own_state(run, my_tasks, aside), _own_state(trun, my_tasks, aside)
    drop = {id(t) for t in my_tasks if any(t.get("run_key") == a.get("run_key") and t.get("task_id") == a.get("task_id") and t.get("map_index") == a.get("map_index")
                                           and t.get("state") == a.get("state") for a in aside)}
    my_tasks = [t for t in my_tasks if id(t) not in drop]
    my_tests = [t for t in tests if t.get("run_key") in run_keys or (t.get("dag_id") in dags and t.get("business_date") == business_date)]
    subs = [s for s in (submissions or []) if p.channel == "outbound" and p.loader and str(s.get("loader") or "").upper() == p.loader.upper()]
    bx = [b for b in (boxes or []) if p.channel == "event" and p.topic and str(b.get("topic") or "") == p.topic]
    cl = [c for c in (calls or []) if p.channel == "api" and p.route and _route_match(p.route, str(c.get("route") or ""))]
    lst = [l for l in (listener or []) if p.channel == "event" and p.topic and str(l.get("topic") or "") == p.topic]
    return {"pipeline": p, "business_date": business_date, "run": run, "transformation_run": trun, "dbt_run": dbt, "tasks": my_tasks, "tasks_aside": aside, "tests": my_tests,
            "registry": reg, "marts": list(marts or []), "intermediate": list(intermediate or []), "held": [h for h in (held or []) if str(h.get("model") or "").lower() in {s.lower() for s in p.staging}],
            "submissions": subs, "boxes": bx, "calls": cl, "listener": lst, "system_events": list(system_events or []), "gate": gate}


def _route_match(pattern: str, route: str) -> bool:
    """/integration/v1/submissions/{id}/status matches /integration/v1/submissions/SUB-1/status."""
    pp, rr = pattern.strip("/").split("/"), route.split("?")[0].strip("/").split("/")
    if len(pp) != len(rr):
        return False
    return all(a == b or (a.startswith("{") and a.endswith("}")) for a, b in zip(pp, rr))
