"""SVC-1 correlation: one record per pipeline and business date that joins what
the registry says about the files, what Airflow says about the run, what dbt
and the checks say about the data, and what the outbound registry says about
the submission. The join key is (dag_id, business_date); nothing is joined
across source databases in SQL, only here, in memory."""
from __future__ import annotations

from datetime import datetime

from ..config import Pipeline


def latest_run(runs: list[dict], dag_id: str, business_date: str) -> dict | None:
    cands = [r for r in runs if r.get("dag_id") == dag_id and (r.get("business_date") == business_date or (not r.get("business_date") and _date_of(r) == business_date))]
    if not cands:
        return None
    return sorted(cands, key=lambda r: (r.get("received_at") or datetime.min, r.get("started_at") or datetime.min))[-1]


def _date_of(r: dict) -> str | None:
    st = r.get("started_at")
    return st.date().isoformat() if isinstance(st, datetime) else None


def correlate(p: Pipeline, business_date: str, *, runs: list[dict], tasks: list[dict], tests: list[dict],
              registry: list[dict] | None = None, held: list[dict] | None = None, submissions: list[dict] | None = None,
              boxes: list[dict] | None = None, calls: list[dict] | None = None, dbt_runs: list[dict] | None = None,
              listener: list[dict] | None = None, system_events: list[dict] | None = None, gate: dict | None = None,
              marts: list[dict] | None = None, intermediate: list[dict] | None = None) -> dict:
    run = latest_run([r for r in runs if r.get("source") != "dbt"], p.dag_id, business_date)
    dbt = latest_run(dbt_runs if dbt_runs is not None else [r for r in runs if r.get("source") == "dbt"], p.dag_id, business_date)
    run_keys = {r["run_key"] for r in (run, dbt) if r}
    my_tasks = [t for t in tasks if t.get("run_key") in run_keys]
    my_tests = [t for t in tests if t.get("run_key") in run_keys or (t.get("dag_id") == p.dag_id and t.get("business_date") == business_date)]
    # each channel's evidence goes only to pipelines of that channel, and only to the one it names
    reg = [r for r in (registry or []) if p.channel == "file" and str(r.get("file_name") or "").upper() in {i.upper() for i in p.interfaces}]
    subs = [s for s in (submissions or []) if p.channel == "outbound" and p.loader and str(s.get("loader") or "").upper() == p.loader.upper()]
    bx = [b for b in (boxes or []) if p.channel == "event" and p.topic and str(b.get("topic") or "") == p.topic]
    cl = [c for c in (calls or []) if p.channel == "api" and p.route and _route_match(p.route, str(c.get("route") or ""))]
    lst = [l for l in (listener or []) if p.channel == "event" and p.topic and str(l.get("topic") or "") == p.topic]
    return {"pipeline": p, "business_date": business_date, "run": run, "dbt_run": dbt, "tasks": my_tasks, "tests": my_tests,
            "registry": reg, "marts": list(marts or []), "intermediate": list(intermediate or []), "held": [h for h in (held or []) if str(h.get("model") or "").lower() in {s.lower() for s in p.staging}],
            "submissions": subs, "boxes": bx, "calls": cl, "listener": lst, "system_events": list(system_events or []), "gate": gate}


def _route_match(pattern: str, route: str) -> bool:
    """/integration/v1/submissions/{id}/status matches /integration/v1/submissions/SUB-1/status."""
    pp, rr = pattern.strip("/").split("/"), route.split("?")[0].strip("/").split("/")
    if len(pp) != len(rr):
        return False
    return all(a == b or (a.startswith("{") and a.endswith("}")) for a, b in zip(pp, rr))
