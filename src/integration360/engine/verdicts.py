"""ENG-1 verdict_computer: the three answers for one pipeline and one business date.

completeness  file: every expected interface ARCHIVED (partial when some; missing when none and past deadline; pending before it)
              event: every box for the topic closed; outbound: every submission terminal; api: the day's calls answered
timeliness    on_time when the pipeline closed before its deadline, late when it closed after or has not closed past it, pending before
correctness   failing when a task failed, a check failed, a file was quarantined or rejected rows exist; warning when rows are held,
              a check warned, a box has gaps, or rows that passed staging were not merged or nothing landed (engine/downstream.py,
              judged once the transformation succeeded or the deadline passed); clean otherwise
status        red when anything failed or is missing past deadline; amber when partial, late, pending past deadline, warnings or holds;
              green when complete, on time and clean; none when nothing is known
closed        an accounting pipeline is open while anything is held or missing; non-accounting closes with holds carried forward
"""
from __future__ import annotations

from datetime import datetime

from ..config import Pipeline, Settings
from .downstream import for_date
from .expectations import deadline, expected_interfaces
from .summary import FAILED_TASK_STATES, FAILING

TERMINAL_SUB = ("ACCEPTED", "COMPLETED", "REJECTED", "FAILED")


def compute(s: Settings, ctx: dict, configs: list[dict] | None = None, now: datetime | None = None) -> dict:
    p: Pipeline = ctx["pipeline"]
    bd = ctx["business_date"]
    now = now or datetime.utcnow()
    if not p.live:
        # the channel is still in development: nothing is judged, so the grid shows no run and the attention list stays quiet
        detail = {"not_live": True, "deadline": None, "finished_at": None, "checks": {"failing": [], "warnings": [], "held": []}, "failed_tasks": [], "registry": []}
        return {"dag_id": p.dag_id, "pipeline_id": p.id, "business_date": bd, "channel": p.channel, "domain": p.domain, "completeness": "unknown",
                "timeliness": "unknown", "correctness": "unknown", "status": "none", "closed": "n/a", "failed_task": None, "error_code": None,
                "held_rows": 0, "failing_checks": 0, "warnings": 0, "reason": "channel not live yet: in development", "detail_json": detail, "detail": detail}
    due = deadline(s, p, bd)
    past_due = bool(due and now > due)
    run, dbt = ctx.get("run"), ctx.get("dbt_run")
    tasks, tests = ctx.get("tasks") or [], ctx.get("tests") or []
    reg, held, subs, boxes, calls = ctx.get("registry") or [], ctx.get("held") or [], ctx.get("submissions") or [], ctx.get("boxes") or [], ctx.get("calls") or []
    detail: dict = {}

    # ---- completeness, by channel
    finished_at = None
    if p.channel == "file":
        by = {r["file_name"]: r for r in reg}
        exp = expected_interfaces(p, configs or [], by)
        archived = [i for i in exp if by.get(i, {}).get("status") == "ARCHIVED"]
        quarantined = [i for i in exp if by.get(i, {}).get("status") == "QUARANTINED"]
        failed = [i for i in exp if by.get(i, {}).get("status") in ("FAILED",)]
        in_flight = [i for i in exp if by.get(i, {}).get("status") in ("RECEIVED", "VALIDATED", "LOADING", "ARCHIVE_FAILED")]
        absent = [i for i in exp if i not in by]
        detail["files"] = {"expected": exp, "archived": archived, "quarantined": quarantined, "failed": failed, "in_flight": in_flight, "absent": absent}
        if exp and len(archived) == len(exp):
            completeness = "complete"
        elif exp and (archived or quarantined or failed or in_flight):
            completeness = "partial"
        elif exp and not past_due:
            completeness = "pending"
        elif exp:
            completeness = "missing"
        else:
            completeness = "unknown" if not run else ("complete" if run.get("state") == "success" else "pending")
        ends = [r.get("archive_ts") for r in reg if r.get("archive_ts")]
        finished_at = max(ends) if ends and len(archived) == len(exp) and exp else None
    elif p.channel == "event":
        closed = [b for b in boxes if b.get("status") in ("CLOSED", "LOADED")]
        open_ = [b for b in boxes if b.get("status") not in ("CLOSED", "LOADED")]
        detail["boxes"] = {"total": len(boxes), "closed": len(closed), "open": len(open_), "gaps": sum(int(b.get("gaps") or 0) for b in boxes),
                           "longest_open_min": max([int(b.get("open_minutes") or 0) for b in open_] or [0])}
        completeness = "complete" if boxes and not open_ else ("partial" if boxes else ("unknown" if not run else ("complete" if run.get("state") == "success" else "pending")))
        lst = ctx.get("listener") or []
        stalled = [l for l in lst if l.get("stalled")]
        detail["listener"] = {"partitions": len(lst), "lag": sum(int(l.get("lag") or 0) for l in lst), "stalled": [f"p{l.get('partition')}" for l in stalled],
                              "idle_minutes": max([int(l.get("idle_minutes") or 0) for l in lst] or [0])}
        gate = ctx.get("gate") or {}
        if gate:
            detail["gate"] = {"satisfied": gate.get("satisfied"), "date_control": gate.get("date_control"), "event_arm": gate["arms"][0]["met"], "file_arm": gate["arms"][1]["met"],
                              "system_event": gate["arms"][0]["conditions"][1]["met"]}
            if p.accounting and completeness == "complete" and not gate["arms"][0]["conditions"][1]["met"] and past_due:
                completeness = "partial"
                detail["gate"]["reason"] = f"{s.gate_system_event} system event not received"
    elif p.channel == "outbound":
        term = [x for x in subs if x.get("terminal")]
        detail["submissions"] = {"total": len(subs), "terminal": len(term), "open": len(subs) - len(term), "rejected_rows": sum(int(x.get("rejected") or 0) for x in subs),
                                 "oldest_open_min": max([int(x.get("age_min") or 0) for x in subs if not x.get("terminal")] or [0])}
        completeness = "complete" if subs and len(term) == len(subs) else ("partial" if subs else ("unknown" if not run else ("complete" if run.get("state") == "success" else "pending")))
    else:  # api
        rej = [c for c in calls if c.get("outcome") in ("REJECTED", "DENIED")]
        err = [c for c in calls if c.get("outcome") == "ERROR"]
        detail["calls"] = {"total": len(calls), "rejected": len(rej), "errors": len(err)}
        completeness = "complete" if calls or (run and run.get("state") == "success") else ("pending" if not past_due else "unknown")

    # ---- timeliness
    if finished_at is None:
        for r in (run, dbt):
            if r and r.get("state") == "success" and isinstance(r.get("ended_at"), datetime):
                finished_at = max(finished_at or r["ended_at"], r["ended_at"])
    if due is None:
        timeliness = "unknown"
    elif finished_at and completeness == "complete":
        timeliness = "on_time" if finished_at <= due else "late"
    else:
        timeliness = "late" if past_due else "pending"
    detail["deadline"] = due.isoformat() if due else None
    detail["finished_at"] = finished_at.isoformat() if finished_at else None

    # ---- correctness
    failed_tasks = [t for t in tasks if str(t.get("state")) in FAILED_TASK_STATES]
    failed_tasks.sort(key=lambda t: t.get("started_at") or datetime.min)
    bad = [t for t in tests if str(t.get("status")) in FAILING]
    warn = [t for t in tests if str(t.get("status")) == "warn"]
    held_rows = sum(int(h.get("held_rows") or 0) for h in held)
    quarantined_files = [r for r in reg if r.get("status") == "QUARANTINED"]
    failed_files = [r for r in reg if r.get("status") == "FAILED"]
    rejected_rows = sum(int(x.get("rejected") or 0) for x in subs)
    gaps = sum(int(b.get("gaps") or 0) for b in boxes)
    rejected_calls = len([c for c in calls if c.get("outcome") in ("REJECTED", "DENIED", "ERROR")])
    reached = for_date(ctx, past_due)
    if reached:
        detail["downstream"] = reached
    if failed_tasks or bad or quarantined_files or failed_files or (run and run.get("state") == "failed") or (dbt and dbt.get("state") == "failed") or rejected_calls:
        correctness = "failing"
    elif held_rows or warn or gaps or rejected_rows or (reached and reached["issues"]):
        correctness = "warning"
    elif run or dbt or reg or boxes or subs or calls:
        correctness = "clean"
    else:
        correctness = "unknown"
    detail["checks"] = {"failing": [t.get("test_name") for t in bad][:5], "warnings": [t.get("test_name") for t in warn][:5], "held": [{"model": h.get("model"), "rows": h.get("held_rows"), "reasons": h.get("reasons")} for h in held if h.get("held_rows")]}
    detail["failed_tasks"] = [{"task_id": t.get("task_id"), "error_code": t.get("error_code"), "error_detail": t.get("error_detail")} for t in failed_tasks[:3]]
    detail["tasks_aside"] = [{"task_key": t.get("task_key"), "task_id": t.get("task_id"), "why": t["why"]} for t in ctx.get("tasks_aside") or []]
    detail["run_key"] = (ctx.get("run") or {}).get("run_key")                     # the run this verdict was judged on (a shared DAG has many per date)
    detail["transformation_run_key"] = (ctx.get("transformation_run") or {}).get("run_key")
    detail["registry"] = [{"file_name": r.get("file_name"), "status": r.get("status"), "error_code": r.get("error_code"), "error_detail": r.get("error_detail"),
                           "promised": r.get("trailer_row_count"), "loaded": r.get("raw_row_count"), "retry": r.get("retry_count")} for r in reg]

    # ---- the status word and the close
    if correctness == "failing" or completeness == "missing":
        status = "red"
    elif completeness in ("partial", "pending") and past_due:
        status = "red" if completeness == "pending" else "amber"
    elif correctness == "warning" or timeliness == "late" or completeness in ("partial", "pending"):
        status = "amber"
    elif completeness == "complete" and correctness == "clean":
        status = "green"
    else:
        status = "none"
    if completeness == "unknown" and correctness == "unknown":
        status = "none"
    if status == "none":
        closed = "n/a"
    elif p.accounting:
        # an accounting date closes only when everything promised is loaded, nothing is failing and no row is held; a warning-level check does not keep it open
        closed = "closed" if completeness == "complete" and correctness != "failing" and not held_rows and not rejected_rows else "open"
    else:
        # a non-accounting date can close with held rows carried forward and visible; rows the provider rejected keep an outbound date open until resolved
        closed = "closed" if completeness == "complete" and correctness != "failing" and not rejected_rows else "open"

    # ---- one line for the board
    reason = _reason(p, completeness, timeliness, correctness, detail, failed_tasks, bad, quarantined_files, failed_files, held_rows, rejected_rows, gaps, rejected_calls, past_due)
    ft = failed_tasks[0] if failed_tasks else None
    ec = (ft or {}).get("error_code") or next((r.get("error_code") for r in quarantined_files + failed_files if r.get("error_code")), None)
    return {"dag_id": p.dag_id, "pipeline_id": p.id, "business_date": bd, "channel": p.channel, "domain": p.domain, "completeness": completeness,
            "timeliness": timeliness, "correctness": correctness, "status": status, "closed": closed, "failed_task": (ft or {}).get("task_id"),
            "error_code": ec, "held_rows": held_rows, "failing_checks": len(bad), "warnings": len(warn), "reason": reason[:400], "detail_json": detail, "detail": detail}


def _reason(p, completeness, timeliness, correctness, detail, failed_tasks, bad, quarantined, failed_files, held_rows, rejected_rows, gaps, rejected_calls, past_due) -> str:
    bits = []
    if quarantined:
        r = quarantined[0]
        bits.append(f"{r['file_name']} quarantined: {r.get('error_code') or 'validation failed'}")
    if failed_files:
        r = failed_files[0]
        bits.append(f"{r['file_name']} FAILED: {r.get('error_code') or 'load failed'}")
    if failed_tasks:
        t = failed_tasks[0]
        bits.append(f"task {t.get('task_id')} failed" + (f": {t.get('error_code') or (t.get('error_detail') or '')[:120]}" if (t.get("error_code") or t.get("error_detail")) else ""))
    if bad:
        bits.append(f"{len(bad)} check{'s' if len(bad) != 1 else ''} failing: " + ", ".join(str(t.get("test_name")) for t in bad[:3]))
    f = detail.get("files") or {}
    if f.get("absent"):
        names = ", ".join(f["absent"][:6]) + (f" and {len(f['absent']) - 6} more" if len(f["absent"]) > 6 else "")
        bits.append(f"{len(f['absent'])} file{'s' if len(f['absent']) != 1 else ''} not arrived: {names}" if past_due
                    else f"waiting for {len(f['absent'])} file{'s' if len(f['absent']) != 1 else ''}: {names}")
    if held_rows:
        bits.append(f"{held_rows} row{'s' if held_rows != 1 else ''} held with a reason")
    bits += [i["text"] for i in (detail.get("downstream") or {}).get("issues") or []]
    if rejected_rows:
        bits.append(f"{rejected_rows} rows rejected by the provider")
    if gaps:
        bits.append(f"{gaps} sequence gap{'s' if gaps != 1 else ''}")
    l = detail.get("listener") or {}
    if l.get("stalled"):
        bits.append(f"listener stalled on {', '.join(l['stalled'])}, lag {l.get('lag')}")
    g = detail.get("gate") or {}
    if g.get("reason"):
        bits.append(g["reason"])
    b = detail.get("boxes") or {}
    if b.get("open"):
        bits.append(f"{b['open']} box{'es' if b['open'] != 1 else ''} open" + (f", longest {b['longest_open_min']} min" if b.get("longest_open_min") else ""))
    if rejected_calls:
        c = detail.get("calls") or {}
        bits.append(f"{rejected_calls} of {c.get('total')} calls rejected or failed")
    s = detail.get("submissions") or {}
    if s.get("open"):
        bits.append(f"{s['open']} submission{'s' if s['open'] != 1 else ''} without a terminal status" + (f", oldest {s['oldest_open_min']} min" if s.get("oldest_open_min") else ""))
    if timeliness == "late" and not bits:
        bits.append("closed after the deadline" if completeness == "complete" else "past the deadline, not complete")
    if not bits:
        if completeness == "complete":
            n = len(detail.get("warnings") or []) if isinstance(detail.get("warnings"), list) else None
            w = f"; {n} warning{'s' if n != 1 else ''}" if n else ("; warnings" if correctness == "warning" else "")
            bits.append(("complete, on time" if timeliness == "on_time" else "complete") + (", clean" if correctness == "clean" else w))
        elif completeness in ("pending", "unknown") and correctness == "unknown":
            bits.append("nothing reported yet" if completeness == "unknown" else "in progress")
        else:
            bits.append("in progress")
    side = sorted({t["task_id"] for t in detail.get("tasks_aside") or [] if t["why"] == "side"})
    if side:
        bits.append(f"{', '.join(side)} did not finish, data not affected")
    return "; ".join(bits)
