"""Per dag summaries from the ingest rows: the latest run, its failed tasks, its
failing checks, a status word; and the per-date history. The shape the CP 360
Run console reads from /pipelines and /history."""
from __future__ import annotations

import json
from datetime import datetime

FAILED_TASK_STATES = ("failed", "up_for_retry")
FAILING = ("fail", "failed", "error")


def summarise(runs: list[dict], tasks: list[dict], tests: list[dict]) -> dict:
    out, latest = {}, {}
    for r in sorted(runs, key=lambda x: (x.get("received_at") or datetime.min, x.get("started_at") or datetime.min)):
        latest[r["dag_id"]] = r
    for dag, r in latest.items():
        rk = r["run_key"]
        ft = [t for t in tasks if t.get("run_key") == rk and str(t.get("state")) in FAILED_TASK_STATES]
        bad = [t for t in tests if (t.get("run_key") == rk or (r.get("business_date") and t.get("business_date") == r.get("business_date") and t.get("dag_id") == dag))
               and str(t.get("status")) in FAILING]
        warn = [t for t in tests if t.get("run_key") == rk and str(t.get("status")) == "warn"]
        status = "red" if r.get("state") == "failed" or ft or bad else ("amber" if warn or r.get("state") in ("running", "queued") else "green")
        out[dag] = {"run": r, "failed_tasks": sorted(ft, key=lambda t: t.get("started_at") or datetime.min), "failing": bad, "warnings": warn, "status": status,
                    "tasks_total": len([t for t in tasks if t.get("run_key") == rk]), "tests_total": len([t for t in tests if t.get("run_key") == rk])}
    return out


def history(runs: list[dict], tasks: list[dict], tests: list[dict], notes: list[dict] | None = None, verdicts: list[dict] | None = None, pipelines=None) -> dict:
    """{dag_id: [{business_date, run_key, state, status, started_at, ended_at, duration_s, failed_task, error_code, failing_checks, check_names,
    warnings, bad_rows, held_rows, note, completeness, timeliness, correctness, closed}]}, newest first. A verdict snapshot, when one exists for the
    dag and date, supplies the three answers and overrides the status word."""
    by_tasks, by_tests = {}, {}
    for t in tasks:
        by_tasks.setdefault(t.get("run_key"), []).append(t)
    for t in tests:
        by_tests.setdefault(t.get("run_key"), []).append(t)
    noted = {(n.get("dag_id"), n.get("business_date")) for n in (notes or []) if n.get("business_date")}
    noted_runs = {(n.get("dag_id"), n.get("finding_key")) for n in (notes or []) if n.get("finding_key")}
    # rows are keyed by pipeline when the verdict names one (several pipelines may share one ingestion DAG); a run with no
    # pipeline's verdict keys by its dag. A dag that only one pipeline uses is answered under both keys, so either name finds it.
    dag_of = {}
    vmap = {}
    for v in sorted((verdicts or []), key=lambda x: x.get("computed_at") or datetime.min):   # the latest verdict for a key wins
        key = v.get("pipeline_id") or v["dag_id"]
        dag_of[key] = v["dag_id"]
        vmap[(key, v["business_date"])] = v
    for p in (pipelines or []):
        dag_of.setdefault(p.id, p.dag_id)
    latest = {}
    for r in sorted(runs, key=lambda x: (x.get("received_at") or datetime.min)):
        bd = r.get("business_date") or (r.get("started_at").date().isoformat() if isinstance(r.get("started_at"), datetime) else None)
        if bd:
            latest[(r["dag_id"], bd)] = r
    run_by = dict(latest)
    # a run of a dag that pipelines claim is answered through those pipelines, not under the dag's own name
    claimed = {p.dag_id for p in (pipelines or [])} | {p.transformation_dag_id for p in (pipelines or []) if p.transformation_dag_id}
    latest = {(k, bd): r for (k, bd), r in latest.items() if k not in claimed or k in dag_of}
    for (key, bd) in vmap:
        latest.setdefault((key, bd), None)
    out = {}
    run_by_key = {r["run_key"]: r for r in runs}
    for (key, bd), r in list(latest.items()):
        v = vmap.get((key, bd))
        dag = dag_of.get(key, key)
        if r is None and v is not None:
            d = v.get("detail") if isinstance(v.get("detail"), dict) else (v.get("detail_json") if isinstance(v.get("detail_json"), dict) else None)
            if d is None and isinstance(v.get("detail_json"), str):
                try:
                    d = json.loads(v["detail_json"])
                except ValueError:
                    d = None
            r = run_by_key.get((d or {}).get("run_key")) or run_by.get((dag, bd))   # the run the verdict was judged on, else the dag's run for the date
        if r is None:
            out.setdefault(key, []).append({"business_date": bd, "run_key": None, "state": None, "status": v["status"], "started_at": None, "ended_at": None, "duration_s": None,
                                            "failed_task": v.get("failed_task"), "error_code": v.get("error_code"), "failing_checks": v.get("failing_checks") or 0, "check_names": [],
                                            "warnings": v.get("warnings") or 0, "bad_rows": v.get("held_rows") or 0, "held_rows": v.get("held_rows") or 0, "note": (dag, bd) in noted,
                                            "completeness": v.get("completeness"), "timeliness": v.get("timeliness"), "correctness": v.get("correctness"), "closed": v.get("closed"), "reason": v.get("reason")})
            continue
        rk = r["run_key"]
        ft = [t for t in by_tasks.get(rk, []) if str(t.get("state")) in ("failed", "up_for_retry")]
        bad = [t for t in by_tests.get(rk, []) if str(t.get("status")) in FAILING]
        warn = [t for t in by_tests.get(rk, []) if str(t.get("status")) == "warn"]
        st, en = r.get("started_at"), r.get("ended_at")
        dur = (en - st).total_seconds() if isinstance(st, datetime) and isinstance(en, datetime) else None
        status = "red" if r.get("state") == "failed" or ft or bad else ("amber" if warn or r.get("state") in ("running", "queued") else "green")
        row = {"business_date": bd, "run_key": rk, "state": r.get("state"), "status": status, "started_at": st, "ended_at": en, "duration_s": dur,
               "failed_task": ft[0].get("task_id") if ft else None, "error_code": (ft[0].get("error_code") or None) if ft else None,
               "failing_checks": len(bad), "check_names": [t.get("test_name") for t in bad][:3], "warnings": len(warn),
               "bad_rows": sum(int(t.get("failures") or 0) for t in bad + warn), "held_rows": None,
               "note": (dag, bd) in noted or any((dag, k) in noted_runs for k in [t.get("task_key") for t in ft] + [t.get("test_key") for t in bad])}
        if v:
            row.update({"status": v["status"], "completeness": v.get("completeness"), "timeliness": v.get("timeliness"), "correctness": v.get("correctness"),
                        "closed": v.get("closed"), "held_rows": v.get("held_rows"), "reason": v.get("reason"),
                        "failed_task": row["failed_task"] or v.get("failed_task"), "error_code": row["error_code"] or v.get("error_code")})
        out.setdefault(key, []).append(row)
    for key in out:
        out[key].sort(key=lambda x: x["business_date"], reverse=True)
    # a dag used by exactly one pipeline answers under the dag's name too
    users = {}
    for key, dag in dag_of.items():
        if key != dag:
            users.setdefault(dag, set()).add(key)
    for dag, keys in users.items():
        if len(keys) == 1 and dag not in out and next(iter(keys)) in out:
            out[dag] = out[next(iter(keys))]
    return out
