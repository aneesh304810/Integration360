"""ENG-16 why: a red or amber verdict in sentences, one per cause, worst first: what happened with the names, codes and times
the verdict was judged on, and what to do about it. Built from the stored verdict, so a date judged earlier explains itself
without being collected again. Nothing is judged here; a green verdict has no reasons."""
from __future__ import annotations

from datetime import datetime, timezone

from ..services.redactor import redact

MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
SHOWN = 6


def _local(iso, tz) -> tuple[datetime | None, str]:
    """A stored UTC time and how the business reads it: 'Dec 29, 6:30 AM'."""
    try:
        t = iso if isinstance(iso, datetime) else datetime.fromisoformat(str(iso))
    except ValueError:
        return None, ""
    t = (t if t.tzinfo else t.replace(tzinfo=timezone.utc)).astimezone(tz or timezone.utc)
    return t, f"{MONTHS[t.month - 1]} {t.day}, {t.hour % 12 or 12}:{t.minute:02d} {'AM' if t.hour < 12 else 'PM'}"


def _span(seconds: float) -> str:
    m = int(seconds // 60)
    d, h, m = m // 1440, m % 1440 // 60, m % 60
    parts = [f"{v} {u}{'s' if v != 1 else ''}" for v, u in ((d, "day"), (h, "hour"), (m, "minute")) if v]
    return " ".join(parts[:2]) or "under a minute"


def _names(xs: list) -> str:
    xs = [str(x) for x in xs]
    return ", ".join(xs[:SHOWN]) + (f" and {len(xs) - SHOWN} more" if len(xs) > SHOWN else "")


def _n(n: int, what: str) -> str:
    return f"{n:,} {what}{'' if n == 1 else 's'}"


def explain(v: dict | None, d: dict, tz=None) -> list[dict]:
    """[{level: red | amber, text, todo}]. v: the verdict; d: its detail."""
    if not v or v.get("status") not in ("red", "amber"):
        return []
    out: list[dict] = []
    add = lambda level, text, todo: out.append({"level": level, "text": redact(text, 600).rstrip("."), "todo": todo})  # noqa: E731
    files, complete = d.get("files") or {}, v.get("completeness") == "complete"
    for r in d.get("registry") or []:
        st = str(r.get("status") or "").upper()
        if st in ("QUARANTINED", "FAILED"):
            say = "was rejected (quarantined)" if st == "QUARANTINED" else "failed to load"
            why = ": ".join(str(x) for x in (r.get("error_code"), r.get("error_detail")) if x)
            add("red", f"{r.get('file_name')} {say}" + (f": {why}" if why else ""), "Correct the file and place it back in landing." if st == "QUARANTINED" else "Fix what the loader reports, then run the file again.")
    for t in d.get("failed_tasks") or []:
        why = ": ".join(str(x) for x in (t.get("error_code"), t.get("error_detail")) if x)
        add("red", f"Airflow task {t.get('task_id')} failed" + (f": {why}" if why else ""), "Open this task's log in Airflow, fix the cause and clear the task.")
    checks = d.get("checks") or {}
    bad = checks.get("failing") or []
    if v.get("failing_checks"):
        add("red", f"{_n(int(v['failing_checks']), 'data check')} failed" + (f": {_names(bad)}" if bad else ""), "Look at the rows behind the failing check.")
    due, due_s = _local(d.get("deadline"), tz) if d.get("deadline") else (None, "")
    late = v.get("timeliness") == "late"
    if files.get("absent"):
        k = len(files["absent"])
        add("red" if v.get("completeness") == "missing" else "amber", f"{_n(k, 'required file')} {'has' if k == 1 else 'have'} not arrived: {_names(files['absent'])}" + (f". The cutoff was {due_s}" if late and due_s else ""),
            "Check the source folder and the vendor's delivery.")
    if files.get("in_flight"):
        add("amber", f"{_n(len(files['in_flight']), 'file')} not finished loading: {_names(files['in_flight'])}", "If it stays like this, check the file's load task in Airflow.")
    for h in checks.get("held") or []:
        codes = [f"{x.get('code')} ({x.get('count')})" for x in h.get("reasons") or [] if x.get("code")]
        add("amber", f"{_n(int(h.get('rows') or 0), 'row')} held in {h.get('model')}" + (f": {_names(codes)}" if codes else ""), "Correct the missing or wrong values; held rows do not reach the target.")
    for i in (d.get("downstream") or {}).get("issues") or []:
        add("amber", i["text"][:1].upper() + i["text"][1:], "Compare the two tables for this date; the model's merge key and filters decide which rows are kept.")
    if checks.get("warnings"):
        add("amber", f"Data check warning: {_names(checks['warnings'])}", "Look at the rows behind the warning.")
    if late and complete:
        fin, fin_s = _local(d.get("finished_at"), tz) if d.get("finished_at") else (None, "")
        add("amber", (f"Finished late: the last step ended {fin_s}, and the cutoff was {due_s}" if v.get("channel") != "file" else f"Arrived late: the last file finished loading {fin_s}, and the cutoff was {due_s}")
            + (f" ({_span((fin - due).total_seconds())} late)" if fin > due else "") if fin and due else "Everything arrived, but after the cutoff",
            "The data is complete. Check why the files came or loaded late.")
    if not out:
        # the other channels, and a run that failed with no task known: the verdict's own line
        add(v["status"], v.get("reason") or "The verdict gives no reason", "")
    return sorted(out, key=lambda x: x["level"] != "red")
