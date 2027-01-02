"""ENG-14 recon_period: the reconciliation over a week or a month, one row per business date and pipeline. The day view
(reconciler) walks one date's interfaces through every stage; this answers "which dates need a look": what arrived against
what was expected, promised against loaded, the rows held in staging, the rows landed in the target, and the interfaces
behind every gap. A file that has not arrived is a gap only once the pipeline's cutoff has passed; until then it is waited for."""
from __future__ import annotations

from datetime import date, datetime, timedelta

from ..config import Settings
from .downstream import check
from .expectations import deadline, expected_interfaces, is_business_day

FAILED = ("QUARANTINED", "FAILED", "ARCHIVE_FAILED")
STATES = ("none", "ok", "held", "short", "waiting", "gap")      # worst last


def date_range(from_bd: str, to_bd: str) -> list[str]:
    a, b = date.fromisoformat(from_bd), date.fromisoformat(to_bd)
    return [(a + timedelta(days=i)).isoformat() for i in range((b - a).days + 1)]


def _total(values):
    seen = [int(v) for v in values if v is not None]
    return sum(seen) if seen else None


def pipeline_date(s: Settings, p, bd: str, rows: list[dict], configs: list[dict], held: dict, landed: dict, now: datetime, merged: dict | None = None) -> dict:
    """One pipeline on one date. held: {model: {date: (total, held)} or None when unreadable}; landed: {table: {date: rows} or None}."""
    names = {i.upper() for i in p.interfaces}
    by: dict[str, dict] = {}
    for r in sorted(rows, key=lambda r: int(r.get("file_registry_id") or 0)):
        n = str(r.get("file_name") or "").upper()
        if n in names:
            by[n] = r                                    # a file delivered again: its latest registry row
    expected = expected_interfaces(p, configs, by) if is_business_day(date.fromisoformat(bd), s) else []
    expected = expected + sorted(n for n in by if n not in expected)      # what came unasked is still reconciled
    due = deadline(s, p, bd)
    past_due = bool(due and now > due)
    gaps, waiting, archived = [], [], 0
    for i in expected:
        r = by.get(i)
        st = str((r or {}).get("status") or "").upper()
        if r is None:
            (gaps.append({"interface": i, "kind": "missing"}) if past_due else waiting.append(i))
        elif st in FAILED:
            gaps.append({"interface": i, "kind": "failed", "status": st, "error_code": r.get("error_code")})
        elif st != "ARCHIVED":
            (gaps.append({"interface": i, "kind": "unfinished", "status": st}) if past_due else waiting.append(i))
        else:
            archived += 1
            a, b = r.get("trailer_row_count"), r.get("raw_row_count")
            if a is not None and b is not None and int(a) != int(b):
                gaps.append({"interface": i, "kind": "rows", "rows": int(a) - int(b)})
    counts = [held[m].get(bd) for m in p.staging if held.get(m) is not None and held[m].get(bd) is not None]
    held_rows = _total(c[1] for c in counts)
    # what passed staging against stage 2 and the target, once the cutoff has passed: this view does not read the runs
    at = lambda src, specs: {str(t).partition("@")[0].strip().upper(): src[t].get(bd) for t in specs if src.get(t) is not None}  # noqa: E731
    passed = {m: held[m][bd][0] - held[m][bd][1] for m in p.staging if held.get(m) is not None and held[m].get(bd) is not None}
    short = [i["text"] for i in check(p, passed, at(merged or {}, p.intermediate), at(landed, p.marts))["issues"]] if past_due and by else []
    state = "none" if not expected else "gap" if gaps else "waiting" if waiting else "short" if short else "held" if held_rows else "ok"
    return {"pipeline_id": p.id, "dag_id": p.dag_id, "pipeline": p.name, "state": state, "expected": len(expected), "arrived": len(by), "archived": archived,
            "promised": _total(r.get("trailer_row_count") for r in by.values()), "loaded": _total(r.get("raw_row_count") for r in by.values()),
            "staged": _total(c[0] for c in counts), "held": held_rows,
            # nothing arrived: a current-state target still counts rows other dates' loads touched, which are not this date's
            "landed": _total(landed[t].get(bd) for t in p.marts if landed.get(t) is not None) if by else None,
            "gaps": gaps, "short": short, "waiting": waiting}


def summarize_period(s: Settings, dates: list[str], registry: list[dict], configs: list[dict], held: dict, landed: dict, now: datetime, pipelines, merged: dict | None = None) -> list[dict]:
    """[{business_date, day, state, pipelines: [...]}], newest first. Weekends and holidays appear only when a file came for them."""
    per: dict[str, list[dict]] = {}
    for r in registry:
        per.setdefault(str(r.get("business_date") or "")[:10], []).append(r)
    out = []
    for bd in sorted(set(dates), reverse=True):
        rows = [pipeline_date(s, p, bd, per.get(bd) or [], configs, held, landed, now, merged) for p in pipelines]
        rows = [r for r in rows if r["state"] != "none"]
        if not rows:
            continue
        out.append({"business_date": bd, "day": s.day_kind(bd), "state": max((r["state"] for r in rows), key=STATES.index), "pipelines": rows})
    return out
