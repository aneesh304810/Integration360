"""Retention: the store keeps events for a while and the derived rows for
longer, as rules.yml says. The purge runs once a day in the observe cycle and
on demand (`integration360 purge`). Nothing is archived elsewhere by it: the
event rows are the archive, and when they go, the runs, tasks, tests and
verdicts derived from them stay for their own period."""
from __future__ import annotations

from datetime import datetime, timedelta

from sqlalchemy import delete

from ..config import Settings, settings
from . import db
from .schema import i360_event, i360_note, i360_run, i360_task, i360_test, int360_alert_log, int360_rollup_daily, int360_verdict_snapshot

DEFAULTS = {"events_days": 90, "runs_days": 400, "tests_days": 400, "verdicts_days": 400, "rollups_days": 800, "alerts_days": 400, "notes_days": 0}


def policy(s: Settings | None = None) -> dict:
    s = s or settings()
    out = dict(DEFAULTS)
    for k, v in (s.rules.get("retention") or {}).items():
        if k in out and isinstance(v, (int, float)) and v >= 0:
            out[k] = int(v)
    return out


def purge(s: Settings | None = None, now: datetime | None = None) -> dict:
    """Delete what is older than its period. A period of 0 keeps forever. Returns rows deleted per table."""
    p = policy(s)
    now = now or db.now()
    out = {}
    with db.engine().begin() as c:
        def cut(days):
            return now - timedelta(days=days)
        if p["events_days"]:
            out["i360_event"] = c.execute(delete(i360_event).where(i360_event.c.received_at < cut(p["events_days"]))).rowcount
        if p["runs_days"]:
            old_runs = [r[0] for r in c.execute(i360_run.select().with_only_columns(i360_run.c.run_key).where(i360_run.c.received_at < cut(p["runs_days"])))]
            n_t = 0
            for i in range(0, len(old_runs), 500):
                chunk = old_runs[i:i + 500]
                n_t += c.execute(delete(i360_task).where(i360_task.c.run_key.in_(chunk))).rowcount
            out["i360_task"] = n_t
            out["i360_run"] = c.execute(delete(i360_run).where(i360_run.c.received_at < cut(p["runs_days"]))).rowcount
        if p["tests_days"]:
            out["i360_test"] = c.execute(delete(i360_test).where(i360_test.c.received_at < cut(p["tests_days"]))).rowcount
        if p["verdicts_days"]:
            out["int360_verdict_snapshot"] = c.execute(delete(int360_verdict_snapshot).where(int360_verdict_snapshot.c.computed_at < cut(p["verdicts_days"]))).rowcount
        if p["rollups_days"]:
            out["int360_rollup_daily"] = c.execute(delete(int360_rollup_daily).where(int360_rollup_daily.c.computed_at < cut(p["rollups_days"]))).rowcount
        if p["alerts_days"]:
            out["int360_alert_log"] = c.execute(delete(int360_alert_log).where(int360_alert_log.c.raised_at < cut(p["alerts_days"]))).rowcount
        if p["notes_days"]:
            out["i360_note"] = c.execute(delete(i360_note).where(i360_note.c.created_at < cut(p["notes_days"]))).rowcount
    out["policy"] = p
    out["ran_at"] = now.isoformat()
    return out
