"""ENG-4 gap_detector: what nobody reported. A pipeline past its deadline with no
run at all, a file expected and never seen, a registry row left in an
in-progress state, a submission with no status past its age, a box open too
long. The loader and Airflow cannot see these; a reader of all of them can."""
from __future__ import annotations

from datetime import datetime

from ..config import Settings
from .expectations import deadline, expected_interfaces


def detect(s: Settings, business_date: str, contexts: list[dict], configs: list[dict], stale_rows: list[dict], now: datetime | None = None,
           box_open_limit_min: int | None = None, submission_age_limit_min: int | None = None, landing: list[dict] | None = None, registry: list[dict] | None = None) -> list[dict]:
    now = now or datetime.utcnow()
    th = s.thresholds
    box_open_limit_min = th["box_open_minutes"] if box_open_limit_min is None else box_open_limit_min
    submission_age_limit_min = th["submission_age_minutes"] if submission_age_limit_min is None else submission_age_limit_min
    out = []
    # files in landing that no active configuration claims: the loader logs them and leaves them; nothing else flags them
    for f in landing or []:
        if f.get("business_date") not in (None, business_date):
            continue
        matches = [c for c in configs if _matches(c, f.get("file") or "")]
        if not matches:
            out.append({"kind": "unmatched_file", "dag_id": None, "business_date": f.get("business_date") or business_date, "severity": "medium", "what": f.get("file"),
                        "message": f"{f.get('file')} is in landing and matches no active file configuration; it will never load and the loader will not flag it"})
        elif len(matches) > 1:
            out.append({"kind": "ambiguous_file", "dag_id": None, "business_date": f.get("business_date") or business_date, "severity": "medium", "what": f.get("file"),
                        "message": f"{f.get('file')} matches {len(matches)} active configurations ({', '.join(str(c.get('file_name')) for c in matches[:3])}); the loader leaves it untouched"})
    # a feed rejected for having no rows: a business decision, not a resend
    for r in registry or []:
        if str(r.get("error_code") or "") == "ZERO_ROWS_NOT_ALLOWED":
            out.append({"kind": "zero_rows_decision", "dag_id": _dag_for(s, r.get("file_name")), "business_date": r.get("business_date") or business_date, "severity": "medium", "what": r.get("file_name"),
                        "message": f"{r.get('file_name')} arrived with no data rows and ALLOW_ZERO_ROWS is 0: decide whether this feed can legitimately be empty"})
    for ctx in contexts:
        p = ctx["pipeline"]
        due = deadline(s, p, business_date)
        past = bool(due and now > due)
        if not ctx.get("run") and not ctx.get("dbt_run") and not ctx.get("registry") and not ctx.get("boxes") and not ctx.get("submissions") and not ctx.get("calls") and past:
            out.append({"kind": "no_run", "dag_id": p.dag_id, "business_date": business_date, "severity": "high",
                        "message": f"{p.name}: nothing reported and the deadline ({p.sla}) has passed"})
        if p.channel == "file":
            have = {r["file_name"] for r in ctx.get("registry") or []}
            dbt = ctx.get("dbt_run")
            if dbt and dbt.get("started_at"):
                by = {r["file_name"]: r for r in ctx.get("registry") or []}
                exp = expected_interfaces(p, configs, by)
                not_in = [i for i in exp if by.get(i, {}).get("status") != "ARCHIVED" or (by[i].get("archive_ts") and by[i]["archive_ts"] > dbt["started_at"])]
                if exp and not_in:
                    out.append({"kind": "transform_on_incomplete", "dag_id": p.dag_id, "business_date": business_date, "severity": "high", "what": ", ".join(not_in[:5]),
                                "message": f"{p.name}: transformation started at {dbt['started_at'].strftime('%H:%M')} with {len(not_in)} of {len(exp)} expected files not loaded ({', '.join(not_in[:3])}); the file-completeness gate did not hold"})
            for i in expected_interfaces(p, configs, have):
                if i not in have and past:
                    out.append({"kind": "missing_file", "dag_id": p.dag_id, "business_date": business_date, "severity": "high", "what": i,
                                "message": f"{p.name}: {i} expected and not received by {p.sla}"})
        for b in ctx.get("boxes") or []:
            if b.get("status") not in ("CLOSED", "LOADED") and int(b.get("open_minutes") or 0) > box_open_limit_min:
                out.append({"kind": "box_open", "dag_id": p.dag_id, "business_date": business_date, "severity": "medium", "what": b.get("box_id"),
                            "message": f"{p.name}: box {b.get('box_id')} partition {b.get('partition')} open {b.get('open_minutes')} min" + (f", {b.get('gaps')} gap(s)" if b.get("gaps") else "")})
        for l in ctx.get("listener") or []:
            if l.get("stalled"):
                out.append({"kind": "listener_stalled", "dag_id": p.dag_id, "business_date": business_date, "severity": "high", "what": f"{l.get('topic')}:{l.get('partition')}",
                            "message": f"{p.name}: listener partition {l.get('partition')} of {l.get('topic')} has lag {l.get('lag')} and no envelope for {l.get('idle_minutes')} min"})
        g = ctx.get("gate") or {}
        if p.channel == "event" and p.accounting and g and past and not g["arms"][0]["conditions"][1]["met"] and not g.get("triggered"):
            out.append({"kind": "system_event_missing", "dag_id": p.dag_id, "business_date": business_date, "severity": "high", "what": s.gate_system_event,
                        "message": f"{p.name}: the {s.gate_system_event} system event has not arrived and the deadline ({p.sla}) has passed; the date cannot trigger on the event arm"})
        for x in ctx.get("submissions") or []:
            if not x.get("terminal") and int(x.get("age_min") or 0) > submission_age_limit_min:
                out.append({"kind": "status_unresolved", "dag_id": p.dag_id, "business_date": business_date, "severity": "medium", "what": x.get("submission_id"),
                            "message": f"{p.name}: submission {x.get('submission_id')} has no terminal status after {x.get('age_min')} min"})
    for r in stale_rows:
        out.append({"kind": "stale_registry", "dag_id": _dag_for(s, r.get("file_name")), "business_date": r.get("business_date"), "severity": "medium",
                    "what": r.get("file_name"), "message": f"{r.get('file_name')} left in {r.get('status')} since {r.get('received_ts')}; the loader will answer INVESTIGATE until it is cleared"})
    return out


def _matches(config: dict, file_name: str) -> bool:
    import re
    pat = str(config.get("file_name_pattern") or "")
    if not pat:
        return False
    try:
        return re.fullmatch(pat, file_name, re.IGNORECASE) is not None
    except re.error:
        return False


def _dag_for(s: Settings, file_name: str | None) -> str | None:
    for p in s.pipelines:
        if file_name and file_name.upper() in {i.upper() for i in p.interfaces}:
            return p.dag_id
    return None
