"""The control evidence for one business date: what was expected, what arrived and when, whether the control totals
held, what ran, what the tests said, what was held back, how the date was closed, what was corrected, who looked at
restricted values, and what the operators wrote. Every line names its source, so an auditor can go and check it."""
from __future__ import annotations

from datetime import datetime

from ..store import repo


def _iso(v) -> str | None:
    return v.isoformat(timespec="seconds") if isinstance(v, datetime) else (str(v) if v else None)


def _control_total(r: dict) -> str:
    f, t, w = r.get("file_row_count"), r.get("trailer_row_count"), r.get("raw_row_count")
    if str(r.get("status")) == "ARCHIVED" and f is not None and t is not None and w is not None:
        return "held" if int(f) == int(t) == int(w) else "mismatch"
    if str(r.get("status")) in ("QUARANTINED", "FAILED", "ARCHIVE_FAILED"):
        return "refused"
    return "not loaded"


def evidence_for(bd: str, s, src, now: datetime | None = None) -> dict:
    now = now or datetime.utcnow()
    file_pipes = [p for p in s.pipelines if p.channel == "file"]
    expected = {}
    for p in file_pipes:
        for i in p.interfaces:
            expected.setdefault(i.upper(), []).append(p.id)
    # deliveries: the registry live when the control connection answers, else the snapshot the store keeps
    registry, reg_source = [], "store snapshot (i360_file_state)"
    try:
        if src.control.available:
            registry = src.control.registry(bd)
            reg_source = "FILE_REGISTRY, read live"
    except Exception:  # noqa: BLE001
        registry = []
    if not registry:
        registry = [{"file_name": k, **v} for k, v in (repo.file_states(bd) or {}).items()]
    seen = {r["file_name"].upper(): r for r in registry}
    expected = {i: ps for i, ps in expected.items() if i in seen or i not in s.optional_feeds}
    deliveries = []
    for name in sorted(set(expected) | set(seen)):
        r = seen.get(name)
        deliveries.append({"interface": name, "pipelines": expected.get(name, []), "expected": name in expected,
                           "status": (r or {}).get("status") or "ABSENT", "src_file_name": (r or {}).get("src_file_name"), "registry_id": (r or {}).get("file_registry_id"),
                           "received_at": _iso((r or {}).get("received_ts")), "validated_at": _iso((r or {}).get("validated_ts")), "loaded_at": _iso((r or {}).get("load_end_ts")),
                           "archived_at": _iso((r or {}).get("archive_ts")), "file_rows": (r or {}).get("file_row_count"), "trailer_rows": (r or {}).get("trailer_row_count"),
                           "raw_rows": (r or {}).get("raw_row_count"), "retries": (r or {}).get("retry_count") or 0, "error_code": (r or {}).get("error_code"),
                           "control_total": _control_total(r) if r else "absent"})
    totals = {k: sum(1 for d in deliveries if d["control_total"] == k) for k in ("held", "mismatch", "refused", "not loaded", "absent")}
    # the runs of the night and what they stopped at
    dags = s.dag_ids() if callable(s.dag_ids) else list(s.dag_ids)
    runs = []
    for dag in sorted(set(dags)):
        for r in repo.runs_for(dag, 10, bd):
            failed = [t for t in r.get("tasks", []) if str(t.get("state")) in ("failed", "up_for_retry")]
            st, en = r.get("started_at"), r.get("ended_at")
            runs.append({"dag_id": dag, "run_id": r.get("run_id"), "state": r.get("state"), "started_at": _iso(st), "ended_at": _iso(en),
                         "duration_s": (en - st).total_seconds() if isinstance(st, datetime) and isinstance(en, datetime) else None,
                         "tasks": len(r.get("tasks", [])), "failed_task": failed[0].get("task_id") if failed else None, "error_code": failed[0].get("error_code") if failed else None})
    # the tests
    tests = []
    for dag in sorted(set(dags)):
        tests += repo.tests_for(dag, bd, limit=1000)
    tcount = {k: sum(1 for t in tests if str(t.get("status")) == k) for k in ("pass", "fail", "warn", "error")}
    failing = [{"model": t.get("model_name"), "test": t.get("test_name"), "column": t.get("column_name"), "status": t.get("status"), "failures": t.get("failures")}
               for t in tests if str(t.get("status")) in ("fail", "error", "warn")]
    # the verdicts and what was held
    verdicts = repo.verdicts(business_date=bd)
    pipes = [{"pipeline_id": v.get("pipeline_id"), "name": next((p.name for p in s.pipelines if p.id == v.get("pipeline_id")), v.get("pipeline_id")), "channel": v.get("channel"),
              "status": v.get("status"), "completeness": v.get("completeness"), "timeliness": v.get("timeliness"), "correctness": v.get("correctness"), "closed": v.get("closed"),
              "held_rows": v.get("held_rows"), "failing_checks": v.get("failing_checks"), "reason": v.get("reason"), "computed_at": _iso(v.get("computed_at"))} for v in verdicts]
    # the date control, the corrections, the notes, the restricted-value lookups
    dc = None
    try:
        dc = src.control.date_control(bd) if src.control.available else None
    except Exception:  # noqa: BLE001
        dc = None
    if dc:
        dc = {k: _iso(v) if isinstance(v, datetime) else v for k, v in dc.items()}
    corrections = [{"kind": c.get("kind"), "file": c.get("file_name"), "before": c.get("before_status"), "after": c.get("after_status"), "detail": c.get("detail"), "detected_at": _iso(c.get("detected_at"))}
                   for c in repo.corrections(days=400, business_date=bd)]
    notes = [{"pipeline": n.get("dag_id"), "root_cause": n.get("root_cause"), "action": n.get("action"), "author": n.get("author"), "at": _iso(n.get("created_at"))}
             for n in repo.notes(days=400) if str(n.get("business_date") or "") == bd]
    looks = [l for l in repo.lookups(days=400, limit=5000) if str(l.get("business_date") or "") == bd]
    access = {"lookups": len(looks), "users": sorted({str(l.get("user_id")) for l in looks}), "datasets": sorted({str(l.get("dataset")) for l in looks}),
              "denied": sum(1 for l in looks if str(l.get("decision")) not in ("allowed", "ok", ""))}
    status = "red" if any(p["status"] == "red" for p in pipes) else ("amber" if any(p["status"] == "amber" for p in pipes) else ("green" if pipes else "none"))
    return {"business_date": bd, "generated_at": now.isoformat(timespec="seconds"), "status": status,
            "summary": {"expected": len(expected), "received": sum(1 for d in deliveries if d["status"] != "ABSENT"), "control_totals": totals, "runs": len(runs),
                        "failed_runs": sum(1 for r in runs if r["state"] == "failed"), "tests": tcount, "held_rows": sum(int(p.get("held_rows") or 0) for p in pipes),
                        "pipelines": {k: sum(1 for p in pipes if p["status"] == k) for k in ("green", "amber", "red")}, "corrections": len(corrections), "lookups": len(looks)},
            "deliveries": deliveries, "runs": runs, "tests": {"counts": tcount, "failing": failing}, "pipelines": pipes, "date_control": dc,
            "corrections": corrections, "notes": notes, "access": access,
            "sources": {"deliveries": reg_source, "runs": "Airflow run and task records (i360_run, i360_task)", "tests": "dbt run results (i360_test)",
                        "pipelines": "verdicts (int360_verdict_snapshot)", "date_control": f"{s.tables['date_control']}, read live" if dc else f"{s.tables['date_control']}: no row for the date, or not readable",
                        "corrections": "i360_correction", "notes": "i360_note", "access": "i360_value_lookup"}}


def evidence_markdown(ev: dict) -> str:
    """The same evidence as a document to file or send."""
    s = ev["summary"]
    L = [f"# Control evidence · business date {ev['business_date']}", "",
         f"Generated {ev['generated_at']} by Integration 360 · overall {ev['status']}", "",
         "## Summary", "",
         f"- Files expected {s['expected']}, received {s['received']}; control totals held {s['control_totals']['held']}, mismatch {s['control_totals']['mismatch']}, refused {s['control_totals']['refused']}, not loaded {s['control_totals']['not loaded']}, absent {s['control_totals']['absent']}",
         f"- Runs {s['runs']}, failed {s['failed_runs']}",
         f"- Tests pass {s['tests']['pass']}, fail {s['tests']['fail']}, warn {s['tests']['warn']}, error {s['tests']['error']}",
         f"- Rows held back {s['held_rows']}; pipelines green {s['pipelines']['green']}, amber {s['pipelines']['amber']}, red {s['pipelines']['red']}",
         f"- Corrections {s['corrections']}; restricted-value lookups {s['lookups']}", "",
         "## Deliveries", "", "| Interface | Status | File | Received | Loaded | File rows | Trailer | RAW rows | Control total | Error |", "|---|---|---|---|---|---:|---:|---:|---|---|"]
    for d in ev["deliveries"]:
        L.append(f"| {d['interface']} | {d['status']} | {d['src_file_name'] or ''} | {d['received_at'] or ''} | {d['loaded_at'] or ''} | {d['file_rows'] if d['file_rows'] is not None else ''} | "
                 f"{d['trailer_rows'] if d['trailer_rows'] is not None else ''} | {d['raw_rows'] if d['raw_rows'] is not None else ''} | {d['control_total']} | {d['error_code'] or ''} |")
    L += ["", "## Runs", "", "| DAG | Run | State | Started | Ended | Tasks | Stopped at |", "|---|---|---|---|---|---:|---|"]
    for r in ev["runs"]:
        L.append(f"| {r['dag_id']} | {r['run_id']} | {r['state']} | {r['started_at'] or ''} | {r['ended_at'] or ''} | {r['tasks']} | {r['failed_task'] or ''} |")
    L += ["", "## Tests", ""]
    if ev["tests"]["failing"]:
        L += ["| Model | Test | Column | Status | Failures |", "|---|---|---|---|---:|"]
        for t in ev["tests"]["failing"]:
            L.append(f"| {t['model'] or ''} | {t['test'] or ''} | {t['column'] or ''} | {t['status']} | {t['failures'] if t['failures'] is not None else ''} |")
    else:
        L.append("No failing or warning test.")
    L += ["", "## Pipelines", "", "| Pipeline | Status | Complete | On time | Correct | Closed | Held rows | Reason |", "|---|---|---|---|---|---|---:|---|"]
    for p in ev["pipelines"]:
        L.append(f"| {p['name']} | {p['status']} | {p['completeness']} | {p['timeliness']} | {p['correctness']} | {p['closed'] or ''} | {p['held_rows'] or 0} | {p['reason'] or ''} |")
    dc = ev.get("date_control")
    L += ["", "## Date control", ""]
    L.append(f"Status {dc['status']}; " + (f"feeds loaded {dc['loaded_feeds']} of {dc['expected_feeds']}; " if dc.get("expected_feeds") is not None else "")
             + (f"missing {dc['missing_feeds']}; " if dc.get("missing_feeds") else "") + (f"blocked {dc['blocked_feeds']}; " if dc.get("blocked_feeds") else "")
             + (f"failed {dc['failed_at']}; " if dc.get("failed_at") else "") + f"SLA cut-off {dc.get('sla_cutoff') or ''}; triggered {dc.get('triggered_at') or ''}; completed {dc.get('completed_at') or ''}; ingestion run {dc.get('ingestion_run_id') or ''}; transformation run {dc.get('transformation_run_id') or ''}"
             if dc else "No date control row for the date, or the table was not readable, when this was generated.")
    L += ["", "## Corrections", ""] + ([f"- {c['kind']} {c['file'] or ''}: {c['before'] or ''} → {c['after'] or ''} ({c['detected_at']})" for c in ev["corrections"]] or ["None recorded."])
    L += ["", "## Operator notes", ""] + ([f"- {n['pipeline']}: root cause: {n['root_cause'] or ''}; action: {n['action'] or ''} ({n['author'] or 'unknown'}, {n['at']})" for n in ev["notes"]] or ["None."])
    a = ev["access"]
    L += ["", "## Access to restricted values", "", f"{a['lookups']} lookup(s) by {len(a['users'])} user(s) on {', '.join(a['datasets']) or 'no dataset'}; {a['denied']} refused. Values are never stored by Integration 360.", "",
          "## Sources", ""] + [f"- {k}: {v}" for k, v in ev["sources"].items()]
    return "\n".join(L) + "\n"
