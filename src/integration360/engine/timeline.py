"""Time travel on one pipeline and business date: everything Integration 360 saw about the date, in the order it saw it, and the
state of the date as it stood at any moment. The store keeps the latest of most things; the history tables keep each change of
the verdict and of the counts, the corrections keep each change of a file, the runs keep when the orchestrator ran, the notes keep
what people wrote. Replaying them up to a moment gives the date as it looked then; the difference between two moments is what
changed in between."""
from __future__ import annotations

import logging
import time
from datetime import datetime

from ..config import settings
from ..store import repo

log = logging.getLogger("integration360.timeline")
SLOW_S = 5.0


def _iso(v):
    return v.isoformat(timespec="seconds") if isinstance(v, datetime) else (str(v) if v else None)


def file_events(src, pipeline, bd: str, cache: dict | None = None, s=None) -> list[dict]:
    """The hub's own history of the date's files, from the registry row's timestamps: received, validated or quarantined, loaded,
    archived. These moments exist from the day the hub started, before Integration 360 first looked, so time travel reaches back
    to them with nothing stored here."""
    out: list[dict] = []
    if src is None or pipeline is None or not getattr(src.control, "available", False):
        return out
    want = {i.upper() for i in (pipeline.interfaces or ())}
    s = s or settings()
    # the registry is read once per date and shared by every pipeline on it: eleven file pipelines, one query
    if cache is not None:
        if ("registry", bd) not in cache:
            cache[("registry", bd)] = src.control.registry(bd)
        rows = cache[("registry", bd)]
    else:
        rows = src.control.registry(bd)
    for r in rows:
        r = {**r, **{k: s.registry_to_utc(r.get(k)) for k in ("received_ts", "validated_ts", "load_start_ts", "load_end_ts", "archive_ts")}}
        fn = str(r.get("file_name") or "").upper()
        if want and fn not in want:
            continue
        st = str(r.get("status") or "").upper()
        if r.get("received_ts"):
            out.append({"at": r["received_ts"], "kind": "file", "interface": fn, "status": "RECEIVED", "title": f"{fn}: file received{(' (retry ' + str(r.get('retry_count')) + ')') if r.get('retry_count') else ''}",
                        "detail": {"status": "RECEIVED", "retry": r.get("retry_count")}})
        if r.get("validated_ts"):
            bad = st == "QUARANTINED" or (r.get("error_code") and st not in ("ARCHIVED",))
            out.append({"at": r["validated_ts"], "kind": "file", "interface": fn, "status": "QUARANTINED" if bad else "VALIDATED",
                        "title": f"{fn}: {'quarantined, ' + str(r.get('error_code') or '') if bad else 'validated, ' + str(r.get('file_row_count') or 0) + ' rows promised'}",
                        "detail": {"status": "QUARANTINED" if bad else "VALIDATED", "file_rows": r.get("file_row_count"), "trailer_rows": r.get("trailer_row_count"), "error_code": r.get("error_code"), "error_detail": r.get("error_detail")}})
        if r.get("load_end_ts"):
            out.append({"at": r["load_end_ts"], "kind": "file", "interface": fn, "status": "LOADED", "title": f"{fn}: {r.get('raw_row_count') or 0} rows loaded into RAW",
                        "detail": {"status": "LOADED", "raw_rows": r.get("raw_row_count")}})
        if r.get("archive_ts"):
            out.append({"at": r["archive_ts"], "kind": "file", "interface": fn, "status": "ARCHIVED", "title": f"{fn}: archived", "detail": {"status": "ARCHIVED"}})
    return out


def _cached(cache, key, fn):
    if cache is None:
        return fn()
    if key not in cache:
        cache[key] = fn()
    return cache[key]


def events_for(dag_id: str, bd: str, src=None, pipeline=None, cache: dict | None = None, s=None) -> list[dict]:
    out: list[dict] = file_events(src, pipeline, bd, cache, s)
    pid = pipeline.id if pipeline is not None else None
    ifaces = tuple(pipeline.interfaces) if pipeline is not None and pipeline.interfaces else None
    # with a cache, the date's history was read in one go (repo.date_history) and is split per pipeline here
    bundle = cache.get(("bundle", bd)) if cache is not None else None
    if bundle is None and cache is not None:
        bundle = cache[("bundle", bd)] = repo.date_history([bd])[bd]
    for v in (repo.verdicts_from(bundle, dag_id, pid) if bundle is not None else repo.verdict_history(dag_id, bd, pid)):
        out.append({"at": v["computed_at"], "kind": "verdict", "status": v["status"], "title": f"verdict {v['status']}: {v.get('reason') or ''}".strip(),
                    "detail": {k: v.get(k) for k in ("completeness", "timeliness", "correctness", "closed", "failed_task", "error_code", "held_rows", "failing_checks", "reason")}})
    for r in (repo.recon_from(bundle, dag_id, pid, ifaces) if bundle is not None else repo.recon_history(dag_id, bd, pid, ifaces)):
        out.append({"at": r["observed_at"], "kind": "counts", "interface": r["interface"], "status": r.get("status"),
                    "title": f"{r['interface']}: {r.get('status') or ''} promised {r.get('promised')} loaded {r.get('loaded')} passed {r.get('passed')} merged {r.get('merged')} landed {r.get('landed')}",
                    "detail": {k: r.get(k) for k in ("status", "promised", "loaded", "staged", "held", "passed", "merged", "landed", "ok")}})
    # what is keyed by the DAG is read once for every pipeline sharing it
    for c in ([x for x in bundle["corrections"] if x.get("dag_id") == dag_id] if bundle is not None else repo.corrections(days=4000, dag_id=dag_id, business_date=bd)):
        if ifaces and c.get("file_name") and str(c["file_name"]).upper() not in {i.upper() for i in ifaces}:
            continue    # a shared DAG's correction to another pipeline's file
        out.append({"at": c["detected_at"], "kind": "correction", "subkind": c["kind"], "file_name": c.get("file_name"), "title": c.get("detail") or c["kind"],
                    "detail": {k: c.get(k) for k in ("kind", "file_name", "before_status", "after_status", "before_error_code", "after_error_code", "before_retry", "after_retry", "before_rows", "after_rows", "run_key")}})
    for run in ([x for x in bundle["runs"] if x.get("dag_id") == dag_id][:50] if bundle is not None else repo.runs_for(dag_id, 50, bd)):
        out.append({"at": run.get("started_at") or run.get("received_at"), "kind": "run", "run_key": run.get("run_key"), "status": run.get("state"),
                    "title": f"run {str(run.get('run_id') or '').split('__')[0] or ''} {run.get('state') or ''}".strip(),
                    "detail": {"run_id": run.get("run_id"), "state": run.get("state"), "started_at": _iso(run.get("started_at")), "ended_at": _iso(run.get("ended_at")),
                               "tasks": [{"task_id": t.get("task_id"), "state": t.get("state"), "error_code": t.get("error_code")} for t in run.get("tasks") or [] if t.get("state") in ("failed", "upstream_failed")][:10]}})
    for n in ([x for x in bundle["notes"] if x.get("dag_id") == dag_id] if bundle is not None else repo.notes(dag_id)):
        if n.get("business_date") == bd:
            out.append({"at": n.get("created_at"), "kind": "note", "title": (n.get("root_cause") or "")[:200], "detail": {"root_cause": n.get("root_cause"), "action": n.get("action"), "author": n.get("author")}})
    out = [e for e in out if isinstance(e.get("at"), datetime)]
    out.sort(key=lambda e: e["at"])
    for e in out:
        e["at"] = _iso(e["at"])
    return out


def state_at(events: list[dict], as_of: str | None) -> dict:
    """The date as it stood at `as_of` (ISO), replaying the events up to it: the verdict then, each interface's counts then,
    the corrections seen by then, the runs by then, the notes by then."""
    cut = as_of or "9999"
    seen = [e for e in events if e["at"] <= cut]
    verdict = next((e for e in reversed(seen) if e["kind"] == "verdict"), None)
    counts: dict[str, dict] = {}
    for e in seen:
        if e["kind"] == "counts":
            counts[e["interface"]] = {"interface": e["interface"], **e["detail"], "as_of": e["at"]}
    return {"as_of": as_of, "verdict": ({"at": verdict["at"], "status": verdict["status"], **verdict["detail"]} if verdict else None),
            "counts": sorted(counts.values(), key=lambda x: x["interface"]),
            "corrections": [e for e in seen if e["kind"] == "correction"], "runs": [e for e in seen if e["kind"] == "run"], "notes": [e for e in seen if e["kind"] == "note"],
            "events_seen": len(seen)}


def diff(a: dict, b: dict) -> dict:
    """What changed between two states: the verdict fields that differ, the interfaces whose counts differ, the corrections and runs added."""
    out = {"verdict": [], "counts": [], "corrections_added": [], "runs_added": []}
    va, vb = a.get("verdict") or {}, b.get("verdict") or {}
    for k in ("status", "completeness", "timeliness", "correctness", "closed", "failed_task", "error_code", "held_rows", "failing_checks", "reason"):
        if (va.get(k) or None) != (vb.get(k) or None):
            out["verdict"].append({"field": k, "from": va.get(k), "to": vb.get(k)})
    ca = {c["interface"]: c for c in a.get("counts") or []}
    for c in b.get("counts") or []:
        p = ca.get(c["interface"]) or {}
        changed = {k: {"from": p.get(k), "to": c.get(k)} for k in ("status", "promised", "loaded", "staged", "held", "passed", "merged", "landed") if (p.get(k) if p.get(k) is not None else None) != (c.get(k) if c.get(k) is not None else None)}
        if changed:
            out["counts"].append({"interface": c["interface"], "changed": changed})
    seen_a = {e["at"] + (e.get("title") or "") for e in a.get("corrections") or []}
    out["corrections_added"] = [e for e in b.get("corrections") or [] if e["at"] + (e.get("title") or "") not in seen_a]
    runs_a = {e.get("run_key") for e in a.get("runs") or []}
    out["runs_added"] = [e for e in b.get("runs") or [] if e.get("run_key") not in runs_a]
    return out


def expected(p, bd: str, src=None, schedules: dict | None = None, s=None) -> dict:
    """schedules: a cache of dag_id -> cron, shared across pipelines and dates so the deployed DAG is read once."""
    """The planned moments of a date on a pipeline, drawn before anything happens: when the files start landing (the window), when
    the ingestion DAG is scheduled to run (its cron, read from the deployed DAG), and the cutoff (the SLA on the next business day).
    Nothing here is observed; it is what the hub plans, so an empty evening still shows what is due and when."""
    s = s or settings()
    win = s.window_start(p, bd)
    due = s.sla_deadline(p, bd)
    sched = ""
    if src is not None and p.dag_id:
        cache = schedules if schedules is not None else {}
        if p.dag_id not in cache:
            try:
                st = src.dag_structure(p.dag_id)
            except Exception:  # noqa: BLE001
                st = None
            cache[p.dag_id] = str((st or {}).get("schedule") or "")
        sched = cache[p.dag_id]
    run_at = s.planned_run(sched, win, bd) if sched else None
    return {"window_from": _iso(win), "ingestion_at": _iso(run_at), "schedule": sched, "due": _iso(due), "live": bool(p.live)}


def timelines(pipelines, bd: str, as_of: str | None = None, compare: str | None = None, src=None, s=None, cache: dict | None = None) -> dict:
    """Time travel across every pipeline for one business date: each pipeline's events, its state now and at the moment asked, and
    what changed; plus the union of moments so one slider can stand every pipeline at the same instant, the planned moments of
    the date, and the day's place in the calendar."""
    out = []
    moments: set[str] = set()
    cache = cache if cache is not None else {}
    schedules = cache.setdefault("schedules", {})
    s = s or settings()
    for p in pipelines:
        t = timeline(p.dag_id, bd, as_of, compare, src=src, pipeline=p, schedules=schedules, s=s, cache=cache)
        moments.update(t["moments"])
        out.append({"pipeline_id": p.id, "dag_id": p.dag_id, "name": p.name, "channel": p.channel, "domain": p.domain, "live": bool(p.live), "interfaces": list(p.interfaces),
                    "events": t["events"], "now": t["now"], "as_of": t["as_of"], "compare": t["compare"], "diff": t["diff"],
                    "expected": t["expected"], "first_seen": t["first_seen"], "last_seen": t["last_seen"]})
    planned = [v for p in out for v in (p["expected"].get("window_from"), p["expected"].get("due")) if v]
    return {"business_date": bd, "as_of": as_of, "compare": compare, "moments": sorted(moments), "pipelines": out, "tz": s.timezone,
            "day_kind": s.day_kind(bd), "axis": {"from": min(list(moments) + planned) if (moments or planned) else None, "to": max(list(moments) + planned) if (moments or planned) else None}}


def timelines_range(pipelines, to_bd: str, days: int, src=None, s=None) -> dict:
    """The timelines of the last `days` business dates up to `to_bd` (weekends and holidays listed as such, with no pipelines):
    the week view draws one ribbon per date from them."""
    from datetime import date, timedelta
    s = s or settings()
    d = date.fromisoformat(to_bd)
    dates = []
    guard = 0
    while len([x for x in dates if x["kind"] == "business"]) < max(1, min(days, 10)) and guard < 40:
        kind = s.day_kind(d.isoformat())
        dates.append({"business_date": d.isoformat(), "kind": kind})
        d -= timedelta(days=1)
        guard += 1
    dates.reverse()
    out = []
    cache: dict = {}    # the registry read once for the whole span, the DAG once, the store in six queries for all the dates
    biz = [x["business_date"] for x in dates if x["kind"] == "business"]
    for bd, bundle in repo.date_history(biz).items():
        cache[("bundle", bd)] = bundle
    if biz and src is not None and getattr(getattr(src, "control", None), "registry_between", None):
        by_date: dict[str, list] = {bd: [] for bd in biz}
        try:
            for r in src.control.registry_between(biz[0], biz[-1]):
                by_date.setdefault(r["business_date"], []).append(r)
            for bd in biz:
                cache[("registry", bd)] = by_date.get(bd, [])
        except Exception:
            pass    # the per-date read in file_events stands in
    for x in dates:
        if x["kind"] == "business":
            out.append({**timelines(pipelines, x["business_date"], src=src, s=s, cache=cache), "kind": "business"})
        else:
            out.append({"business_date": x["business_date"], "kind": x["kind"], "moments": [], "pipelines": [], "day_kind": x["kind"]})
    return {"to": to_bd, "days": days, "dates": out, "tz": s.timezone}


def calendar(from_bd: str, to_bd: str, s=None) -> dict:
    """Every calendar day in [from_bd, to_bd] with its kind: business, weekend or holiday."""
    from datetime import date, timedelta
    s = s or settings()
    a, b = date.fromisoformat(from_bd), date.fromisoformat(to_bd)
    if b < a:
        a, b = b, a
    if (b - a).days > 400:
        b = a + timedelta(days=400)
    days = []
    d = a
    while d <= b:
        days.append({"date": d.isoformat(), "kind": s.day_kind(d.isoformat())})
        d += timedelta(days=1)
    return {"from": a.isoformat(), "to": b.isoformat(), "weekend": sorted(s.weekend), "holidays": sorted(h for h in s.holidays if a.isoformat() <= h <= b.isoformat()), "days": days}


def timeline(dag_id: str, bd: str, as_of: str | None = None, compare: str | None = None, src=None, pipeline=None, schedules: dict | None = None, s=None, cache: dict | None = None) -> dict:
    timing: dict = {}
    t0 = time.monotonic()
    events = events_for(dag_id, bd, src, pipeline, cache, s)
    timing["events_s"] = round(time.monotonic() - t0, 3)
    now_state = state_at(events, None)
    then = state_at(events, as_of) if as_of else None
    other = state_at(events, compare) if compare else None
    t1 = time.monotonic()
    exp = expected(pipeline, bd, src, schedules, s) if pipeline is not None else {"window_from": None, "ingestion_at": None, "schedule": "", "due": None, "live": True}
    timing["expected_s"] = round(time.monotonic() - t1, 3)
    timing["total_s"] = round(time.monotonic() - t0, 3)
    if timing["total_s"] >= SLOW_S:
        slow = "the deployed DAG's schedule (the Airflow metadata database)" if timing["expected_s"] >= timing["events_s"] else "the date's events (the hub registry and the store)"
        log.warning("timeline slow: %s %s took %.1fs; slowest part: %s (events %.1fs, expected %.1fs)", dag_id, bd, timing["total_s"], slow, timing["events_s"], timing["expected_s"])
    return {"dag_id": dag_id, "business_date": bd, "events": events, "moments": [e["at"] for e in events], "now": now_state, "as_of": then,
            "expected": exp, "timing": timing,
            "file_moments": sum(1 for e in events if e["kind"] == "file"),
            "compare": other, "diff": (diff(other if other else then, now_state) if (then or other) else None) if not (then and other) else diff(other, then),
            "first_seen": events[0]["at"] if events else None, "last_seen": events[-1]["at"] if events else None}
