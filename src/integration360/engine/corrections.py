"""Backfills and corrections, found by comparing what the registry and Airflow say now with what they said at the last
observation of the same business date. Nothing in the hub marks a correction; the registry keeps one row per file and date and
overwrites it, so the only way to say "this file was corrected on this date" is to remember the row and notice it change.

Kinds:
  corrected_file   a file that was QUARANTINED, FAILED or ARCHIVE_FAILED is now ARCHIVED (the retry count usually went up)
  reloaded         an ARCHIVED file was archived again with a different row count or a later archive time
  regressed        a file that was ARCHIVED is now failed or in progress again
  rerun            a second or later Airflow run for a date that already had one, on or near the date
  backfill         a backfill job (Airflow run id backfill__) or a manual run started two or more days after the business date
  restated         this date's load rewrote rows of earlier business dates (a configured stage 2 or mart table)
  restated_by      rows of this date were rewritten by a later date's load
"""
from __future__ import annotations

from datetime import date, datetime

from ..store import repo

GOOD = {"ARCHIVED"}
BAD = {"QUARANTINED", "FAILED", "ARCHIVE_FAILED"}


def _row(r: dict, dag_id: str | None) -> dict:
    return {"dag_id": dag_id, "business_date": r["business_date"], "file_name": r["file_name"], "status": r.get("status"), "error_code": r.get("error_code"),
            "retry_count": int(r.get("retry_count") or 0), "file_row_count": r.get("file_row_count"), "raw_row_count": r.get("raw_row_count"), "archive_ts": r.get("archive_ts")}


def detect_files(bd: str, registry: list[dict], dag_for, now: datetime | None = None) -> list[dict]:
    """Compare the registry rows for the date with the stored states; record what changed; store the new states."""
    now = now or datetime.utcnow()
    before = repo.file_states(bd)
    out: list[dict] = []
    states = []
    for r in registry:
        fn = r["file_name"]
        cur = _row(r, dag_for(fn))
        states.append(cur)
        prev = before.get(fn)
        if not prev:
            continue
        ps, cs = str(prev.get("status") or ""), str(cur["status"] or "")
        kind = None
        if ps in BAD and cs in GOOD:
            kind = "corrected_file"
        elif ps in GOOD and cs in GOOD and (cur["raw_row_count"] != prev.get("raw_row_count") or (cur["archive_ts"] and prev.get("archive_ts") and cur["archive_ts"] > prev["archive_ts"])):
            kind = "reloaded"
        elif ps in GOOD and cs not in GOOD:
            kind = "regressed"
        elif ps in BAD and cs in BAD and (cur["retry_count"] > int(prev.get("retry_count") or 0) or str(cur["error_code"] or "") != str(prev.get("error_code") or "")):
            kind = "corrected_file"      # tried again and failed again, possibly for another reason: still a correction attempt
        if not kind:
            continue
        detail = {
            "corrected_file": f"{fn}: was {ps}{' (' + str(prev.get('error_code')) + ')' if prev.get('error_code') else ''}, now {cs}{' (' + str(cur['error_code']) + ')' if cur['error_code'] else ''}"
                              + (f", retry {prev.get('retry_count') or 0} to {cur['retry_count']}" if cur["retry_count"] != int(prev.get("retry_count") or 0) else ""),
            "reloaded": f"{fn}: archived again, rows {prev.get('raw_row_count')} to {cur['raw_row_count']}",
            "regressed": f"{fn}: was ARCHIVED, now {cs}{' (' + str(cur['error_code']) + ')' if cur['error_code'] else ''}",
        }[kind]
        row = {"correction_key": f"file:{bd}:{fn}:{now.strftime('%Y%m%d%H%M%S')}"[:300], "kind": kind, "dag_id": cur["dag_id"], "business_date": bd, "file_name": fn,
               "before_status": ps, "after_status": cs, "before_error_code": prev.get("error_code"), "after_error_code": cur["error_code"],
               "before_retry": int(prev.get("retry_count") or 0), "after_retry": cur["retry_count"], "before_rows": prev.get("raw_row_count"), "after_rows": cur["raw_row_count"],
               "run_key": None, "detail": detail[:600], "detected_at": now}
        repo.save_correction(row)
        out.append(row)
    repo.save_file_states(states)
    return out


def detect_restatements(bd: str, pipeline, stage2, target, now: datetime | None = None, registry: list[dict] | None = None) -> list[dict]:
    """Rows this date's load changed that belong to earlier business dates, per configured table: a business correction (a
    position booked with the wrong quantity and corrected days later) arrives as a new file for a new date and rewrites the
    old record; the registry sees only a normal file. Two records come out of one count: "restated" on the later date (this
    load rewrote N rows of earlier dates) and "restated_by" on each earlier date (N of its rows were rewritten by the later
    date's load, carried by these files). Both are recorded once and updated when the count moves."""
    now = now or datetime.utcnow()
    out: list[dict] = []
    specs = list(getattr(pipeline, "restatements", ()) or ())
    if not specs:
        return out
    mine = {i.upper() for i in getattr(pipeline, "interfaces", ()) or ()}
    files = sorted({r["file_name"] for r in (registry or []) if r.get("file_name") in mine and str(r.get("status") or "").upper() == "ARCHIVED"})
    known = {c["correction_key"]: c for c in repo.corrections(days=400, dag_id=pipeline.dag_id) if c["kind"] in ("restated", "restated_by")}
    for spec in specs:
        body, _, layer = str(spec).rpartition("@") if str(spec).endswith(("@stage2", "@target")) else (str(spec), "", "stage2")
        rdr = target if layer == "target" else stage2
        if rdr is None or not rdr.available:
            continue
        for r in rdr.restated([body], bd):
            if not r.get("rows"):
                continue
            key = f"restated:{bd}:{pipeline.dag_id}:{r['table']}"[:300]
            prev = known.get(key)
            if prev and int(prev.get("after_rows") or 0) == r["rows"]:
                continue
            carried = f", carried by {', '.join(files)}" if files else ""
            row = {"correction_key": key, "kind": "restated", "dag_id": pipeline.dag_id, "business_date": bd, "file_name": r["table"],
                   "before_status": None, "after_status": None, "before_error_code": None, "after_error_code": None, "before_retry": None, "after_retry": None,
                   "before_rows": int(prev.get("after_rows") or 0) if prev else None, "after_rows": r["rows"], "run_key": None,
                   "detail": f"{r['table']}: this date's load changed {r['rows']:,} rows that belong to earlier business dates"
                             + (f" (back to {r['earliest']})" if r.get("earliest") else "") + f", by {r['updated_column']} against {r['business_column']}"
                             + (f"; {r['closed_versions']:,} earlier versions closed by {r['system_end_column']} and kept" if r.get("closed_versions") is not None else "") + carried,
                   "detected_at": now}
            repo.save_correction(row)
            out.append(row)
            # the earlier dates: each one tagged with what the later load rewrote of it
            for d in r.get("dates") or []:
                k2 = f"restated_by:{d['business_date']}:{pipeline.dag_id}:{r['table']}:{bd}"[:300]
                p2 = known.get(k2)
                if p2 and int(p2.get("after_rows") or 0) == d["rows"]:
                    continue
                row2 = {"correction_key": k2, "kind": "restated_by", "dag_id": pipeline.dag_id, "business_date": d["business_date"], "file_name": r["table"],
                        "before_status": None, "after_status": None, "before_error_code": None, "after_error_code": None, "before_retry": None, "after_retry": None,
                        "before_rows": int(p2.get("after_rows") or 0) if p2 else None, "after_rows": d["rows"], "run_key": None,
                        "detail": f"{r['table']}: {d['rows']:,} rows of this business date were rewritten by the {bd} load{carried}", "detected_at": now}
                repo.save_correction(row2)
                out.append(row2)
    return out


def detect_reruns(bd: str, runs: list[dict], now: datetime | None = None) -> list[dict]:
    """A dag with two or more runs for the date: every run after the first is a rerun, recorded once by its run key."""
    now = now or datetime.utcnow()
    out: list[dict] = []
    by_dag: dict[str, list[dict]] = {}
    for r in runs:
        # only the orchestrator's runs count: a dbt result or a check posted for the same date is another source's record of the same run
        if r.get("business_date") == bd and str(r.get("source") or "airflow") == "airflow":
            by_dag.setdefault(r["dag_id"], []).append(r)
    known = {c["run_key"] for c in repo.corrections(days=400, business_date=bd) if c.get("run_key")}
    for dag, rs in by_dag.items():
        rs = sorted(rs, key=lambda x: (x.get("started_at") or datetime.min))
        for i in range(1, len(rs)):
            if rs[i]["run_key"] in known:
                continue
            prev, cur = rs[i - 1], rs[i]
            rid = str(cur.get("run_id") or "")
            # Airflow names what started the run: scheduled__ is the schedule, backfill__ a backfill job, manual__ a person or an API call
            how = "backfill" if rid.startswith("backfill__") else ("manual" if rid.startswith("manual__") else "scheduled")
            kind = "backfill" if how == "backfill" or (how == "manual" and isinstance(cur.get("started_at"), datetime) and (cur["started_at"].date() - date.fromisoformat(bd)).days >= 2) else "rerun"
            row = {"correction_key": f"rerun:{cur['run_key']}"[:300], "kind": kind, "dag_id": dag, "business_date": bd, "file_name": None,
                   "before_status": prev.get("state"), "after_status": cur.get("state"), "before_error_code": None, "after_error_code": None, "before_retry": None, "after_retry": None,
                   "before_rows": None, "after_rows": None, "run_key": cur["run_key"],
                   "detail": (f"{how} run {i + 1} for the date" + (f", started {cur['started_at'].date().isoformat()}" if isinstance(cur.get("started_at"), datetime) else "")
                              + f": the previous run ended {prev.get('state')}, this one {cur.get('state') or 'is running'}")[:600], "detected_at": now}
            repo.save_correction(row)
            out.append(row)
    return out
