"""File ingestion analytics over a window of the file registry: daily health, expected against received, the error trends,
row-count reconciliation, retries, processing latency, and the places where the configuration and the outcomes disagree.
Pure: rows in, a summary out; the router reads the rows and the rules. ARCHIVED counts as success and QUARANTINED, FAILED and
ARCHIVE_FAILED as failure; the in-progress states are reported apart. A configured daily file is expected only on a business
day of the calendar, never on a weekend or a holiday."""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from statistics import median

SUCCESS = {"ARCHIVED"}
FAILURE = {"QUARANTINED", "FAILED", "ARCHIVE_FAILED"}


def _minutes(a, b) -> float | None:
    if not isinstance(a, datetime) or not isinstance(b, datetime):
        return None
    return round((b - a).total_seconds() / 60.0, 1)


def _d(s: str) -> date:
    return date.fromisoformat(s[:10])


def summarize(rows: list[dict], configs: list[dict], *, from_bd: str, to_bd: str, retry_threshold: int = 3, lag_days: int = 2, recurring_min: int = 3,
              is_business_day=None, now: datetime | None = None, optional=()) -> dict:
    is_business_day = is_business_day or (lambda d: d.weekday() < 5)
    now = now or datetime.utcnow()
    cfg = {c["file_name"].upper(): c for c in configs}
    daily = [c for c in cfg.values() if str(c.get("delivery_frequency") or "DAILY").upper() == "DAILY" and c["file_name"].upper() not in optional]
    by_date: dict[str, Counter] = defaultdict(Counter)
    by_file: dict[str, dict] = defaultdict(lambda: {"total": 0, "archived": 0, "failed": 0, "in_progress": 0, "errors": Counter(), "zero_rows": 0, "last_seen": "", "rows_loaded": 0})
    by_error: Counter = Counter()
    error_file: dict[str, Counter] = defaultdict(Counter)
    inconsistencies: list[dict] = []
    retries: list[dict] = []
    latency: dict[str, list[float]] = defaultdict(list)
    lagged: list[dict] = []
    recon_mismatch: list[dict] = []
    seen_dates: set[str] = set()
    for r in rows:
        bd, fn, st = r["business_date"], (r.get("file_name") or "").upper(), (r.get("status") or "").upper()
        seen_dates.add(bd)
        d = by_date[bd]; d["total"] += 1
        f = by_file[fn]; f["total"] += 1; f["last_seen"] = max(f["last_seen"], bd)
        if st in SUCCESS:
            d["archived"] += 1; f["archived"] += 1
            if not (r.get("raw_row_count") or 0):
                d["zero_rows"] += 1; f["zero_rows"] += 1
            f["rows_loaded"] += int(r.get("raw_row_count") or 0)
            m = _minutes(r.get("received_ts"), r.get("archive_ts"))
            if m is not None:
                latency[bd].append(m)
            counts = [r.get("file_row_count"), r.get("trailer_row_count"), r.get("raw_row_count")]
            if len({int(c) for c in counts if c is not None}) > 1:
                recon_mismatch.append({"business_date": bd, "file_name": fn, "file_rows": r.get("file_row_count"), "trailer_rows": r.get("trailer_row_count"), "raw_rows": r.get("raw_row_count")})
        elif st in FAILURE:
            d["failed"] += 1; f["failed"] += 1
            code = (r.get("error_code") or "UNKNOWN").upper()
            by_error[code] += 1; f["errors"][code] += 1; error_file[code][fn] += 1
            if code == "ZERO_ROWS_NOT_ALLOWED" and cfg.get(fn, {}).get("allow_zero_rows"):
                inconsistencies.append({"kind": "zero_rows_rejected_but_allowed", "business_date": bd, "file_name": fn, "code": code,
                                        "detail": "the registry rejected an empty file, but FILE_SCHEMA_CONFIG now allows zero rows for it: the rule changed after the fact, or the loader read another configuration"})
        else:
            d["in_progress"] += 1; f["in_progress"] += 1
        rc = int(r.get("retry_count") or 0)
        if rc >= retry_threshold:
            retries.append({"business_date": bd, "file_name": fn, "retry_count": rc, "status": st, "error_code": r.get("error_code")})
        rt = r.get("received_ts")
        if isinstance(rt, datetime) and (rt.date() - _d(bd)).days > lag_days:
            lagged.append({"business_date": bd, "file_name": fn, "received": rt.date().isoformat(), "days_late": (rt.date() - _d(bd)).days, "status": st})
    # expected against received, business days only
    expected_dates = []
    d0, d1 = _d(from_bd), _d(to_bd)
    cur = d0
    while cur <= d1:
        if is_business_day(cur) and cur <= now.date():
            expected_dates.append(cur.isoformat())
        cur += timedelta(days=1)
    missing: list[dict] = []
    for bd in expected_dates:
        have = {(r.get("file_name") or "").upper() for r in rows if r["business_date"] == bd}
        if not have:
            missing.append({"business_date": bd, "missing": len(daily), "of": len(daily), "files": [], "note": "no file at all for the date"})
            continue
        miss = sorted(c["file_name"] for c in daily if c["file_name"] not in have)
        if miss:
            missing.append({"business_date": bd, "missing": len(miss), "of": len(daily), "files": miss})
    # recurring failures: the same file with the same code at least recurring_min times
    recurring = sorted(({"file_name": fn, "code": code, "count": n} for code, fc in error_file.items() for fn, n in fc.items() if n >= recurring_min), key=lambda x: -x["count"])
    dates_out = []
    for bd in sorted(by_date):
        c = by_date[bd]
        done = c["archived"] + c["failed"]
        lat = latency.get(bd) or []
        dates_out.append({"business_date": bd, "total": c["total"], "archived": c["archived"], "failed": c["failed"], "in_progress": c["in_progress"], "zero_rows": c["zero_rows"],
                          "success_pct": round(100.0 * c["archived"] / done, 1) if done else None,
                          "latency_median_min": round(median(lat), 1) if lat else None, "latency_max_min": round(max(lat), 1) if lat else None,
                          "expected": len(daily) if bd in expected_dates else None})
    files_out = []
    for fn in sorted(by_file):
        f = by_file[fn]
        top = f["errors"].most_common(1)
        files_out.append({"file_name": fn, "configured": fn in cfg, "allow_zero_rows": bool(cfg.get(fn, {}).get("allow_zero_rows")), "target_raw_table": cfg.get(fn, {}).get("target_raw_table"),
                          "total": f["total"], "archived": f["archived"], "failed": f["failed"], "in_progress": f["in_progress"], "zero_rows": f["zero_rows"], "rows_loaded": f["rows_loaded"],
                          "top_error": top[0][0] if top else None, "top_error_count": top[0][1] if top else 0, "last_seen": f["last_seen"]})
    total = len(rows); archived = sum(1 for r in rows if (r.get("status") or "").upper() in SUCCESS); failed = sum(1 for r in rows if (r.get("status") or "").upper() in FAILURE)
    return {
        "window": {"from": from_bd, "to": to_bd, "business_days": len(expected_dates), "dates_seen": len(seen_dates)},
        "totals": {"records": total, "archived": archived, "failed": failed, "in_progress": total - archived - failed, "success_pct": round(100.0 * archived / (archived + failed), 1) if archived + failed else None,
                   "configured": len(cfg), "observed": len(by_file), "with_retries": sum(1 for r in rows if int(r.get("retry_count") or 0) > 0), "max_retry": max((int(r.get("retry_count") or 0) for r in rows), default=0)},
        "by_date": dates_out,
        "by_error": [{"code": c, "count": n, "pct": round(100.0 * n / failed, 1) if failed else 0.0, "files": len(error_file[c])} for c, n in by_error.most_common()],
        "by_file": sorted(files_out, key=lambda x: (-x["failed"], x["file_name"])),
        "recurring": recurring,
        "inconsistencies": inconsistencies,
        "retries": sorted(retries, key=lambda x: -x["retry_count"]),
        "lagged": sorted(lagged, key=lambda x: -x["days_late"]),
        "recon_mismatch": recon_mismatch,
        "missing": missing,
        "coverage": {"configured_not_seen": sorted(set(cfg) - set(by_file)), "seen_not_configured": sorted(set(by_file) - set(cfg))},
        "rules": {"retry_threshold": retry_threshold, "lag_days": lag_days, "recurring_min": recurring_min},
    }
