"""One collection: pull what the pull-mode sources have, observe the business dates, and write a ledger row saying what
happened, so the console can tell a day that was collected from a day that was not. The initial load and the nightly Airflow
run both come through here; the in-process scheduler's cycle is the same thing with mode "cycle".

When a collection fails, the ledger row says which step failed and why (redacted), and `state()` reports `live_fallback`: the
console then reads the connectors directly (`live()`) for the dates the store does not have."""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta, timezone

from ..adapters import Sources
from ..config import Settings, settings
from ..services.redactor import redact
from ..store import db, repo
from .observe import business_dates, observe, pull

log = logging.getLogger("integration360.collect")


def collect(src: Sources, dates: list[str] | None = None, since: datetime | None = None, mode: str = "manual", requested_by: str = "api",
            s: Settings | None = None, now: datetime | None = None, progress=None) -> dict:
    """Pull, then observe each date. Never raises: the ledger row carries the failure and the console falls back to live reads.
    `progress(stage, info)` is called as the work moves: the CLI prints it, a long window otherwise looks stuck."""
    import time as _time
    s = s or settings()
    tell = progress or (lambda stage, info: None)
    try:
        purged = repo.purge_empty_corrections()
        if purged:
            tell("purged", {"corrections": purged})
    except Exception:  # noqa: BLE001
        pass
    now = now or datetime.now(timezone.utc)
    dates = sorted(set(dates or business_dates(back=1)))
    since = since or (now - timedelta(days=2))
    cid = f"col_{now.strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:6]}"
    row = {"collection_id": cid, "mode": mode, "requested_by": requested_by, "dates_json": dates, "since": since.replace(tzinfo=None), "started_at": db.now(),
           "status": "running", "sources_json": {k: {"available": v.get("available"), "reason": v.get("reason") or ""} for k, v in src.status().items()}}
    repo.save_collection(row)
    step = "pull"
    try:
        tell("start", {"collection_id": cid, "dates": len(dates), "since": since.isoformat(), "sources": [k for k, v in row["sources_json"].items() if v.get("available")]})
        t0 = _time.monotonic()
        try:
            row["pulled_json"] = pull(src, since, progress=tell)
        except TypeError:                      # a pull that takes no progress (a test's stand-in)
            row["pulled_json"] = pull(src, since)
        tell("pulled", {**{k: v for k, v in row["pulled_json"].items() if k != "run_dates"}, "seconds": round(_time.monotonic() - t0, 1)})
        # a correction: a file re-dropped for an older date, a rerun of an older DAG run. The registry's timestamps and the
        # pulled runs' business dates say which dates moved since the window start; those are observed again, however old,
        # so the verdict for that date changes with the correction. Capped so a bulk reload cannot swamp one collection.
        touched: set[str] = set(row["pulled_json"].get("run_dates") or [])
        still_open: set[str] = set()
        if mode != "initial":
            # a date still open at its last verdict is judged again: waiting turns into not arrived once the cutoff passes
            try:
                still_open = set(repo.open_dates(14, now.date().isoformat()))
            except Exception as e:  # noqa: BLE001
                log.warning("open dates not read: %s", type(e).__name__)
        if src.control.available and mode != "initial":
            try:
                touched |= set(src.control.touched_dates(since))
            except Exception as e:  # noqa: BLE001
                log.warning("touched dates not read: %s", type(e).__name__)
        added = sorted(d for d in touched if d not in dates and d <= now.date().isoformat())[-20:]
        rejudged = sorted(d for d in still_open if d not in dates and d not in added and d <= now.date().isoformat())[-20:]
        if added or rejudged:
            dates = sorted(set(dates) | set(added) | set(rejudged))
            row["dates_json"] = dates
            if added:
                row["pulled_json"]["reobserved"] = added     # a correction touched these dates
            if rejudged:
                row["pulled_json"]["rejudged"] = rejudged    # still open at the last verdict: judged again against the clock
        step = "observe"
        done, failed = [], []
        total_v = total_g = 0
        for i, bd in enumerate(dates):
            t1 = _time.monotonic()
            try:
                res = observe(src, [bd], s)
                total_v += len(res["verdicts"]); total_g += len(res["gaps"]); done.append(bd)
                tell("observed", {"date": bd, "n": i + 1, "of": len(dates), "verdicts": len(res["verdicts"]), "gaps": len(res["gaps"]),
                                  "red": sum(1 for v in res["verdicts"] if v.get("status") == "red"), "seconds": round(_time.monotonic() - t1, 1)})
            except Exception as e:  # noqa: BLE001
                log.exception("observe failed for %s: %s", bd, type(e).__name__)
                failed.append(bd); row["error"] = redact(f"observe {bd}: {type(e).__name__}: {e}", 1000)
                tell("failed", {"date": bd, "n": i + 1, "of": len(dates), "error": row["error"], "seconds": round(_time.monotonic() - t1, 1)})
        row.update(verdicts=total_v, gaps=total_g, status="failed" if failed and not done else ("partial" if failed else "succeeded"),
                   failed_step="observe" if failed else None)
    except Exception as e:  # noqa: BLE001
        log.exception("collection %s failed at %s: %s", cid, step, type(e).__name__)
        row.update(status="failed", failed_step=step, error=redact(f"{step}: {type(e).__name__}: {e}", 1000))
    row["ended_at"] = db.now()
    repo.save_collection(row)
    return {**row, "dates": dates}


def state(s: Settings | None = None, now: datetime | None = None, limit: int = 10) -> dict:
    """The recent collections and whether the console should read the connectors directly."""
    s = s or settings()
    now = now or datetime.now(timezone.utc)
    rows = repo.collections(limit)
    latest = rows[0] if rows else None
    expected_s = max(int(s.observe_every_s or 0), 0)
    reason = ""
    if latest is None:
        fallback, reason = True, "nothing has been collected yet"
    elif latest["status"] in ("failed", "partial"):
        fallback, reason = True, f"the last collection ({latest['mode']}, {latest.get('requested_by') or ''}) {latest['status']} at {latest['failed_step'] or 'observe'}: {latest.get('error') or ''}".strip()
    elif latest["status"] == "running" and latest["started_at"] and (now.replace(tzinfo=None) - latest["started_at"]) > timedelta(hours=2):
        fallback, reason = True, "a collection has been running for over two hours"
    elif latest["ended_at"] and (now.replace(tzinfo=None) - latest["ended_at"]) > (timedelta(seconds=max(3 * expected_s, 3600)) if expected_s else timedelta(hours=30)):
        # three cycles with the in-process scheduler on; thirty hours when Airflow's nightly collection is the only one
        fallback, reason = True, f"the last collection ended {int((now.replace(tzinfo=None) - latest['ended_at']).total_seconds() // 60)} minutes ago"
    else:
        fallback = False
    last_ok = next((r for r in rows if r["status"] == "succeeded"), None)
    return {"live_fallback": fallback, "reason": reason, "latest": latest, "last_succeeded": last_ok, "collections": rows,
            "collected_dates": sorted({d for r in rows if r["status"] in ("succeeded", "partial") for d in (r.get("dates") or [])})}


def live(src: Sources, dag_id: str, bd: str, s: Settings | None = None, now: datetime | None = None) -> dict:
    """The observation straight from the connectors, nothing stored: the Airflow run and tasks for the date, the control registry
    rows for the pipeline's interfaces, the held rows per staging model, the stage 2 and target counts. For the dates a failed
    collection left behind."""
    s = s or settings()
    now = now or datetime.now(timezone.utc)
    p = s.pipeline(dag_id)
    dag_id = p.dag_id if p else dag_id          # a pipeline id resolves to the DAG it runs on
    out = {"mode": "live", "dag_id": dag_id, "pipeline_id": p.id if p else None, "business_date": bd, "read_at": now.isoformat(), "sources": {}, "run": None, "tasks": [], "registry": [], "held": [], "intermediate": [], "marts": [], "date_control": None}
    y, m, d = (int(x) for x in bd.split("-"))
    since = datetime(y, m, d, tzinfo=timezone.utc) - timedelta(days=1)
    try:
        if src.airflow.available:
            evs = [e for e in src.airflow.pull(since) if e.get("dag_id") == dag_id and (e.get("business_date") in (bd, bd.replace("-", "")) or not e.get("business_date"))]
            runs = [e for e in evs if e.get("kind") == "run"]
            run = sorted(runs, key=lambda e: e.get("start_date") or "")[-1] if runs else None
            out["run"] = {k: run.get(k) for k in ("run_id", "state", "start_date", "end_date", "business_date")} if run else None
            out["tasks"] = [{k: e.get(k) for k in ("task_id", "map_index", "state", "try_number", "duration", "error_code", "error_detail")} for e in evs if e.get("kind") == "task" and (not run or e.get("run_id") == run.get("run_id"))]
            out["sources"]["airflow"] = "read"
        else:
            out["sources"]["airflow"] = f"off: {src.airflow.reason or 'not configured'}"
    except Exception as e:  # noqa: BLE001
        out["sources"]["airflow"] = redact(f"failed: {type(e).__name__}", 200)
    try:
        if src.control.available:
            rows = src.control.registry(bd)
            want = {i.upper() for i in (p.interfaces if p else ())}
            out["registry"] = [{k: r.get(k) for k in ("FILE_NAME", "STATUS", "FILE_ROW_COUNT", "TRAILER_ROW_COUNT", "RAW_ROW_COUNT", "RETRY_COUNT", "ERROR_CODE")} for r in rows if not want or str(r.get("FILE_NAME") or "").upper() in want]
            for r in out["registry"]:
                r["ERROR_CODE"] = redact(str(r.get("ERROR_CODE") or ""), 100) or None
            out["date_control"] = src.control.date_control(bd)
            out["sources"]["control"] = "read"
        else:
            out["sources"]["control"] = "off: the control connection is not configured"
    except Exception as e:  # noqa: BLE001
        out["sources"]["control"] = redact(f"failed: {type(e).__name__}", 200)
    try:
        if p and src.hub.available:
            out["held"] = [h for h in (src.hub.held(mname, bd) for mname in p.staging) if h]
            out["sources"]["staging"] = "read"
        if p and src.intermediate.available and p.intermediate:
            out["intermediate"] = src.intermediate.counts(p.intermediate, bd); out["sources"]["intermediate"] = "read"
        if p and src.target.available and p.marts:
            out["marts"] = src.target.counts(p.marts, bd); out["sources"]["target"] = "read"
    except Exception as e:  # noqa: BLE001
        out["sources"]["oracle"] = redact(f"failed: {type(e).__name__}", 200)
    # one word for the console: what the connectors say right now
    st = (out["run"] or {}).get("state")
    reg_bad = [r for r in out["registry"] if str(r.get("STATUS") or "").upper() in ("QUARANTINED", "FAILED", "ARCHIVE_FAILED")]
    held = sum(int(h.get("held_rows") or 0) for h in out["held"])
    if st == "failed" or reg_bad:
        out["status"], out["reason"] = "red", (f"run {st}" if st == "failed" else "") + ("; " if st == "failed" and reg_bad else "") + (f"{len(reg_bad)} file(s) {', '.join(sorted({str(r['STATUS']) for r in reg_bad}))}" if reg_bad else "")
    elif st in ("running", "queued") or (out["run"] is None and out["sources"].get("airflow") == "read"):
        out["status"], out["reason"] = "amber", ("run still " + st) if st else "no run for this date yet"
    elif held:
        out["status"], out["reason"] = "amber", f"{held} rows held in staging"
    elif st == "success":
        out["status"], out["reason"] = "green", "run succeeded; files archived" if out["registry"] else "run succeeded"
    else:
        out["status"], out["reason"] = "none", "nothing readable from the connectors for this date"
    return out
