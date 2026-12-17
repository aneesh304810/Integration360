"""SVC-2 status normaliser: every source has its own words for the same thing.
Airflow says success, failed, upstream_failed, up_for_retry; dbt says pass, fail,
warn, error; the loader says ARCHIVED, QUARANTINED, FAILED; the submission
registry says ACCEPTED, PARTIALLY_PROCESSED, REJECTED. One vocabulary here:
queued, running, success, warning, failed, skipped, unknown."""
from __future__ import annotations

_MAP = {
    "airflow": {"success": "success", "failed": "failed", "upstream_failed": "skipped", "up_for_retry": "running", "running": "running",
                "queued": "queued", "scheduled": "queued", "deferred": "running", "skipped": "skipped", "removed": "skipped", "restarting": "running"},
    "dbt": {"pass": "success", "success": "success", "fail": "failed", "error": "failed", "warn": "warning", "skipped": "skipped", "runtime error": "failed"},
    "check": {"pass": "success", "passed": "success", "fail": "failed", "failed": "failed", "error": "failed", "warn": "warning", "warning": "warning"},
    "loader": {"archived": "success", "validated": "running", "loading": "running", "received": "running", "quarantined": "failed", "failed": "failed",
               "archive_failed": "warning", "skipped": "skipped", "investigate": "warning"},
    "submission": {"generated": "queued", "submitted": "running", "processing": "running", "accepted": "success", "completed": "success", "processed": "success", "responded": "success",
                   "partially_processed": "warning", "rejected": "failed", "failed": "failed", "status_unresolved": "warning"},
    "box": {"received": "running", "boxed": "running", "pulled": "running", "loaded": "success", "closed": "success", "gap": "warning",
            "not_found": "warning", "failed": "failed", "open": "running"},
    "gateway": {"202": "success", "200": "success", "201": "success", "4xx": "failed", "5xx": "failed", "accepted": "success", "rejected": "failed", "confirmed": "success"},
}

TERMINAL = {"success", "failed", "skipped"}


def normalize(source: str, state: str | None) -> str:
    s = str(state or "").strip().lower()
    m = _MAP.get(source.lower(), {})
    if s in m:
        return m[s]
    if source.lower() == "gateway" and s.isdigit():
        return "success" if s.startswith("2") else ("failed" if s[0] in "45" else "unknown")
    return "unknown"


def status_word(normalized: list[str]) -> str:
    """The console's colour word for a set of normalised states: red, amber, green, none."""
    if not normalized:
        return "none"
    if "failed" in normalized:
        return "red"
    if "warning" in normalized or "running" in normalized or "queued" in normalized:
        return "amber"
    if all(s in ("success", "skipped") for s in normalized):
        return "green"
    return "amber"
