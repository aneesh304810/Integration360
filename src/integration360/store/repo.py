"""Reads and writes against the store. Every write is an upsert on the row's key,
so a repeated posting or a repeated observation cycle never duplicates. Every
read returns plain dicts."""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta

from sqlalchemy import Table, and_, or_, select

from . import db
from .schema import i360_value_lookup, i360_collection, i360_correction, i360_event, i360_file_state, i360_recon_history, i360_verdict_history, i360_lineage_edge, i360_lineage_manifest, i360_lineage_node, i360_note, i360_run, i360_task, i360_test, int360_alert_log, int360_rollup_daily, int360_saved_view, int360_verdict_snapshot


def _rows(res) -> list[dict]:
    return [dict(r._mapping) for r in res]


GENERATION = [0]    # bumped on every write: read caches key on it


def generation() -> int:
    return GENERATION[0]


def upsert(table: Table, key: str, row: dict) -> None:
    GENERATION[0] += 1
    cols = {c.name for c in table.columns}
    clean = {k: v for k, v in row.items() if k in cols}
    with db.engine().begin() as c:
        exists = c.execute(select(table.c[key]).where(table.c[key] == clean[key])).first()
        if exists:
            # a later, partial posting (a log event without the business date, say) keeps what an earlier one knew
            upd = {k: v for k, v in clean.items() if k != key and v is not None}
            if upd:
                c.execute(table.update().where(table.c[key] == clean[key]).values(**upd))
        else:
            c.execute(table.insert().values(**clean))


def upsert_many(table: Table, key: str, rows: list[dict]) -> int:
    for r in rows:
        upsert(table, key, r)
    return len(rows)


# ---------------------------------------------------------------- ingest rows
def save_run(run: dict) -> None:
    upsert(i360_run, "run_key", {**run, "received_at": run.get("received_at") or db.now()})


def save_tasks(tasks: list[dict]) -> int:
    return upsert_many(i360_task, "task_key", [{**t, "received_at": t.get("received_at") or db.now()} for t in tasks])


def save_tests(tests: list[dict]) -> int:
    return upsert_many(i360_test, "test_key", [{**t, "received_at": t.get("received_at") or db.now()} for t in tests])


def save_events(rows: list[dict]) -> dict:
    """Insert the events whose id is new; count the duplicates. The listener's dedupe lives here."""
    cols = {c.name for c in i360_event.columns}
    new = dup = 0
    with db.engine().begin() as c:
        for r in rows:
            clean = {k: v for k, v in r.items() if k in cols}
            clean.setdefault("received_at", db.now())
            if c.execute(select(i360_event.c.event_id).where(i360_event.c.event_id == clean["event_id"])).first():
                dup += 1
                continue
            c.execute(i360_event.insert().values(**clean))
            new += 1
    return {"new": new, "duplicates": dup}


def events(dag_id: str | None = None, business_date: str | None = None, since: datetime | None = None, event: str | None = None,
           correlation_id: str | None = None, limit: int = 500) -> list[dict]:
    q = select(i360_event)
    if dag_id:
        q = q.where(i360_event.c.dag_id == dag_id)
    if business_date:
        q = q.where(i360_event.c.business_date == business_date)
    if since:
        q = q.where(or_(i360_event.c.event_ts >= since, and_(i360_event.c.event_ts.is_(None), i360_event.c.received_at >= since)))
    if event:
        q = q.where(i360_event.c.event == event)
    if correlation_id:
        q = q.where(i360_event.c.correlation_id == correlation_id)
    q = q.order_by(i360_event.c.event_ts.desc(), i360_event.c.received_at.desc()).limit(limit)
    with db.engine().connect() as c:
        return _rows(c.execute(q))


def event_counts(business_date: str | None = None) -> dict:
    with db.engine().connect() as c:
        q = select(i360_event.c.event, i360_event.c.status)
        if business_date:
            q = q.where(i360_event.c.business_date == business_date)
        out: dict = {}
        for ev, st in c.execute(q):
            out.setdefault(ev, {}).setdefault(st or "", 0)
            out[ev][st or ""] += 1
        return out


def recent(days: int) -> tuple[list[dict], list[dict], list[dict]]:
    since = db.now() - timedelta(days=days)
    with db.engine().connect() as c:
        runs = _rows(c.execute(select(i360_run).where(i360_run.c.received_at >= since).order_by(i360_run.c.received_at)))
        keys = [r["run_key"] for r in runs][-2000:]
        tasks, tests = [], []
        for i in range(0, len(keys), 200):
            chunk = keys[i:i + 200]
            tasks += _rows(c.execute(select(i360_task).where(i360_task.c.run_key.in_(chunk))))
            tests += _rows(c.execute(select(i360_test).where(i360_test.c.run_key.in_(chunk))))
    for t in tests:
        t.pop("bad_rows_json", None)
    return runs, tasks, tests


def get_run(run_key: str) -> dict | None:
    with db.engine().connect() as c:
        r = c.execute(select(i360_run).where(i360_run.c.run_key == run_key)).first()
    return dict(r._mapping) if r else None


def runs_for(dag_id: str, limit: int = 20, business_date: str | None = None) -> list[dict]:
    with db.engine().connect() as c:
        q = select(i360_run).where(i360_run.c.dag_id == dag_id)
        if business_date:
            q = q.where(i360_run.c.business_date == business_date)
        runs = _rows(c.execute(q.order_by(i360_run.c.received_at.desc()).limit(limit)))
        for r in runs:
            r["tasks"] = _rows(c.execute(select(i360_task).where(i360_task.c.run_key == r["run_key"]).order_by(i360_task.c.started_at)))
    return runs


def tests_for(dag_id: str, business_date: str | None = None, status: str | None = None, limit: int = 200) -> list[dict]:
    with db.engine().connect() as c:
        q = select(i360_test).where(i360_test.c.dag_id == dag_id)
        if business_date:
            q = q.where(i360_test.c.business_date == business_date)
        if status:
            q = q.where(i360_test.c.status == status.lower())
        rows = _rows(c.execute(q.order_by(i360_test.c.received_at.desc()).limit(limit)))
    for r in rows:
        bj = r.pop("bad_rows_json", None)
        try:
            r["bad_rows"] = json.loads(bj) if bj else []
        except ValueError:
            r["bad_rows"] = []
    return rows


def search(q: str, limit: int = 50) -> dict:
    like = f"%{q.strip().upper()}%"
    from sqlalchemy import func
    with db.engine().connect() as c:
        runs = _rows(c.execute(select(i360_run.c.run_key, i360_run.c.dag_id, i360_run.c.run_id, i360_run.c.business_date, i360_run.c.state)
                               .where(or_(func.upper(i360_run.c.dag_id).like(like), func.upper(i360_run.c.run_id).like(like), i360_run.c.business_date.like(like)))
                               .order_by(i360_run.c.received_at.desc()).limit(limit)))
        tasks = _rows(c.execute(select(i360_task.c.task_key, i360_task.c.run_key, i360_task.c.dag_id, i360_task.c.task_id, i360_task.c.state, i360_task.c.error_code)
                                .where(or_(func.upper(i360_task.c.task_id).like(like), func.upper(i360_task.c.error_code).like(like)))
                                .order_by(i360_task.c.received_at.desc()).limit(limit)))
        tests = _rows(c.execute(select(i360_test.c.test_key, i360_test.c.run_key, i360_test.c.dag_id, i360_test.c.business_date, i360_test.c.rule_kind,
                                       i360_test.c.model_name, i360_test.c.test_name, i360_test.c.column_name, i360_test.c.status, i360_test.c.failures)
                                .where(or_(func.upper(i360_test.c.test_name).like(like), func.upper(i360_test.c.column_name).like(like),
                                           func.upper(i360_test.c.model_name).like(like), func.upper(i360_test.c.node_id).like(like)))
                                .order_by(i360_test.c.received_at.desc()).limit(limit)))
    return {"q": q, "runs": runs, "tasks": tasks, "findings": tests}


# ---------------------------------------------------------------- notes (ST-5)
def add_note(dag_id: str, root_cause: str, action: str, author: str = "", finding_key: str | None = None, business_date: str | None = None) -> str:
    nid = uuid.uuid4().hex[:32]
    with db.engine().begin() as c:
        c.execute(i360_note.insert().values(note_id=nid, dag_id=dag_id[:200], business_date=(business_date or None), finding_key=(finding_key or None),
                                            root_cause=root_cause[:2000], action=action[:2000], author=author[:100], created_at=db.now()))
    return nid


def notes(dag_id: str | None = None, days: int | None = None) -> list[dict]:
    with db.engine().connect() as c:
        q = select(i360_note)
        if dag_id:
            q = q.where(i360_note.c.dag_id == dag_id)
        if days:
            q = q.where(i360_note.c.created_at >= db.now() - timedelta(days=days))
        return _rows(c.execute(q.order_by(i360_note.c.created_at.desc())))


# ---------------------------------------------------------------- verdicts (ST-1), rollups (ST-2)
VERDICT_FIELDS = ("status", "completeness", "timeliness", "correctness", "closed", "failed_task", "error_code", "held_rows", "failing_checks", "reason")
RECON_FIELDS = ("status", "promised", "loaded", "staged", "held", "passed", "merged", "landed", "ok")


def _history_where(table, dag_id: str, business_date: str, pipeline_id: str | None):
    """Rows of one pipeline's history. Pipelines sharing one ingestion DAG are told apart by pipeline_id; rows written before
    that column existed carry none and belong to the DAG alone, so they count only when the DAG is not shared."""
    w = and_(table.c.dag_id == dag_id, table.c.business_date == business_date)
    if pipeline_id:
        w = and_(w, or_(table.c.pipeline_id == pipeline_id, table.c.pipeline_id.is_(None)))
    return w


def record_verdict_history(v: dict, at: datetime) -> bool:
    """Append the verdict when it differs from the last one recorded for the pipeline and date. Returns whether it was appended."""
    pid = v.get("pipeline_id") or None
    with db.engine().connect() as c:
        last = _rows(c.execute(select(i360_verdict_history).where(_history_where(i360_verdict_history, v["dag_id"], v["business_date"], pid))
                               .order_by(i360_verdict_history.c.computed_at.desc()).limit(1)))
    if last and (last[0].get("pipeline_id") or None) in (pid, None) and all((last[0].get(k) or None) == (v.get(k) or None) for k in VERDICT_FIELDS):
        if pid and last[0].get("pipeline_id") is None and _dag_is_shared(v["dag_id"], v["business_date"]):
            pass    # an untagged row on a shared DAG is some pipeline's: write this pipeline's own line
        else:
            return False
    row = {k: v.get(k) for k in VERDICT_FIELDS}
    row.update(history_key=f"{pid or v['dag_id']}:{v['business_date']}:{at.strftime('%Y%m%d%H%M%S%f')}"[:300], dag_id=v["dag_id"], pipeline_id=pid,
               business_date=v["business_date"], computed_at=at)
    upsert(i360_verdict_history, "history_key", row)
    return True


def _dag_is_shared(dag_id: str, business_date: str) -> bool:
    """Whether more than one pipeline was judged on this DAG for the date (the verdict snapshot keeps one row per pipeline)."""
    with db.engine().connect() as c:
        q = select(int360_verdict_snapshot.c.pipeline_id).where(and_(int360_verdict_snapshot.c.dag_id == dag_id, int360_verdict_snapshot.c.business_date == business_date))
        return len({r[0] for r in c.execute(q)}) > 1


def record_recon_history(dag_id: str, business_date: str, rows: list[dict], at: datetime, pipeline_id: str | None = None) -> int:
    """Append each interface's counts when they differ from the last recorded. Returns how many were appended."""
    with db.engine().connect() as c:
        prev = _rows(c.execute(select(i360_recon_history).where(_history_where(i360_recon_history, dag_id, business_date, pipeline_id))
                               .order_by(i360_recon_history.c.observed_at)))
    last = {}
    for r in prev:
        last[r["interface"]] = r
    n = 0
    for r in rows:
        iface = str(r.get("interface") or "")
        cur = {k: (("true" if r[k] else "false") if k == "ok" and r.get(k) is not None else r.get(k)) for k in RECON_FIELDS}
        p = last.get(iface)
        if p and all((p.get(k) if p.get(k) is not None else None) == (cur.get(k) if cur.get(k) is not None else None) for k in RECON_FIELDS):
            continue
        upsert(i360_recon_history, "history_key", {**cur, "history_key": f"{pipeline_id or dag_id}:{business_date}:{iface}:{at.strftime('%Y%m%d%H%M%S%f')}"[:300], "dag_id": dag_id,
                                                   "pipeline_id": pipeline_id, "business_date": business_date, "interface": iface[:100], "observed_at": at})
        n += 1
    return n


def verdict_history(dag_id: str, business_date: str, pipeline_id: str | None = None) -> list[dict]:
    """One pipeline's verdicts for the date, oldest first. With a pipeline id, rows tagged for another pipeline are left out;
    untagged rows (written before the tag existed) are kept only until the pipeline has a tagged row of its own."""
    with db.engine().connect() as c:
        rows = _rows(c.execute(select(i360_verdict_history).where(_history_where(i360_verdict_history, dag_id, business_date, pipeline_id)).order_by(i360_verdict_history.c.computed_at)))
    return _own(rows, pipeline_id)


def recon_history(dag_id: str, business_date: str, pipeline_id: str | None = None, interfaces: tuple[str, ...] | None = None) -> list[dict]:
    with db.engine().connect() as c:
        rows = _rows(c.execute(select(i360_recon_history).where(_history_where(i360_recon_history, dag_id, business_date, pipeline_id)).order_by(i360_recon_history.c.observed_at)))
    rows = _own(rows, pipeline_id)
    if interfaces:
        want = {i.upper() for i in interfaces}
        rows = [r for r in rows if str(r.get("interface") or "").upper() in want or not r.get("interface")]
    return rows


def _own(rows: list[dict], pipeline_id: str | None) -> list[dict]:
    if not pipeline_id or not any(r.get("pipeline_id") == pipeline_id for r in rows):
        return rows
    return [r for r in rows if r.get("pipeline_id") == pipeline_id]


def _for_pipeline(rows: list[dict], dag_id: str, pipeline_id: str | None) -> list[dict]:
    """The rows of one pipeline out of a date's rows, by the same rule as _history_where and _own: its DAG, tagged for it or untagged."""
    mine = [r for r in rows if r.get("dag_id") == dag_id and (not pipeline_id or (r.get("pipeline_id") or None) in (pipeline_id, None))]
    return _own(mine, pipeline_id)


def date_history(dates: list[str]) -> dict[str, dict]:
    """Everything the timelines need for a set of business dates, read in six queries however many pipelines there are: the
    verdict and count history, the runs with their tasks, the corrections and the notes. A week across an Oracle store is a
    handful of round trips instead of hundreds. Split per pipeline with verdicts_from / recon_from."""
    out = {bd: {"verdicts": [], "recon": [], "runs": [], "corrections": [], "notes": []} for bd in dates}
    if not dates:
        return out
    with db.engine().connect() as c:
        for r in _rows(c.execute(select(i360_verdict_history).where(i360_verdict_history.c.business_date.in_(dates)).order_by(i360_verdict_history.c.computed_at))):
            out.setdefault(r["business_date"], out[dates[0]])["verdicts"].append(r)
        for r in _rows(c.execute(select(i360_recon_history).where(i360_recon_history.c.business_date.in_(dates)).order_by(i360_recon_history.c.observed_at))):
            out.setdefault(r["business_date"], out[dates[0]])["recon"].append(r)
        runs = _rows(c.execute(select(i360_run).where(i360_run.c.business_date.in_(dates)).order_by(i360_run.c.received_at.desc())))
        keys = [r["run_key"] for r in runs]
        tasks: dict[str, list] = {}
        for i in range(0, len(keys), 500):
            for t in _rows(c.execute(select(i360_task).where(i360_task.c.run_key.in_(keys[i:i + 500])).order_by(i360_task.c.started_at))):
                tasks.setdefault(t["run_key"], []).append(t)
        for r in runs:
            r["tasks"] = tasks.get(r["run_key"], [])
            out.setdefault(r["business_date"], out[dates[0]])["runs"].append(r)
        for r in _rows(c.execute(select(i360_correction).where(i360_correction.c.business_date.in_(dates)).order_by(i360_correction.c.detected_at.desc()))):
            out.setdefault(r["business_date"], out[dates[0]])["corrections"].append(r)
        for r in _rows(c.execute(select(i360_note).where(i360_note.c.business_date.in_(dates)).order_by(i360_note.c.created_at.desc()))):
            out.setdefault(r["business_date"], out[dates[0]])["notes"].append(r)
    return out


def verdicts_from(bundle: dict, dag_id: str, pipeline_id: str | None = None) -> list[dict]:
    return _for_pipeline(bundle.get("verdicts") or [], dag_id, pipeline_id)


def recon_from(bundle: dict, dag_id: str, pipeline_id: str | None = None, interfaces: tuple[str, ...] | None = None) -> list[dict]:
    rows = _for_pipeline(bundle.get("recon") or [], dag_id, pipeline_id)
    if interfaces:
        want = {i.upper() for i in interfaces}
        rows = [r for r in rows if str(r.get("interface") or "").upper() in want or not r.get("interface")]
    return rows


def file_states(business_date: str) -> dict[str, dict]:
    with db.engine().connect() as c:
        rows = _rows(c.execute(select(i360_file_state).where(i360_file_state.c.business_date == business_date)))
    return {r["file_name"]: r for r in rows}


def save_file_states(rows: list[dict]) -> None:
    for r in rows:
        upsert(i360_file_state, "state_key", {**r, "state_key": f"{r['business_date']}:{r['file_name']}"[:120], "observed_at": db.now()})


def save_correction(row: dict) -> None:
    upsert(i360_correction, "correction_key", {**row, "detected_at": row.get("detected_at") or db.now()})


def corrections(days: int = 31, dag_id: str | None = None, business_date: str | None = None) -> list[dict]:
    with db.engine().connect() as c:
        q = select(i360_correction).where(i360_correction.c.detected_at >= db.now() - timedelta(days=days))
        if dag_id:
            q = q.where(i360_correction.c.dag_id == dag_id)
        if business_date:
            q = q.where(i360_correction.c.business_date == business_date)
        return _rows(c.execute(q.order_by(i360_correction.c.detected_at.desc())))


def save_collection(row: dict) -> None:
    r = dict(row)
    for k in ("dates_json", "pulled_json", "sources_json"):
        if isinstance(r.get(k), (dict, list)):
            r[k] = json.dumps(r[k], default=str)
    upsert(i360_collection, "collection_id", r)


def collections(limit: int = 20) -> list[dict]:
    with db.engine().connect() as c:
        rows = _rows(c.execute(select(i360_collection).order_by(i360_collection.c.started_at.desc()).limit(limit)))
    for r in rows:
        for k, name in (("dates_json", "dates"), ("pulled_json", "pulled"), ("sources_json", "sources")):
            try:
                r[name] = json.loads(r.pop(k) or ("[]" if name == "dates" else "{}"))
            except ValueError:
                r[name] = [] if name == "dates" else {}
    return rows


def open_dates(days: int = 14, today: str | None = None) -> list[str]:
    """Business dates in the window whose latest verdict is still open: amber, or closed == 'open'. A collection observes
    them again, so a date that was waiting for files turns 'not arrived' once its cutoff passes, with no registry change."""
    since = (datetime.utcnow() - timedelta(days=days)).date().isoformat()
    today = today or datetime.utcnow().date().isoformat()
    out: set[str] = set()
    with db.engine().connect() as c:
        q = select(int360_verdict_snapshot.c.business_date, int360_verdict_snapshot.c.status, int360_verdict_snapshot.c.closed).where(int360_verdict_snapshot.c.business_date >= since)
        for bd, status, closed in c.execute(q):
            if bd <= today and (status == "amber" or (closed == "open" and status != "none")):
                out.add(bd)
    return sorted(out)


def save_verdict(v: dict) -> None:
    # keyed by pipeline when the verdict names one: several pipelines may share one ingestion DAG
    row = {**v, "verdict_key": f"{v.get('pipeline_id') or v['dag_id']}:{v['business_date']}"[:260], "computed_at": db.now()}
    if isinstance(row.get("detail_json"), (dict, list)):
        row["detail_json"] = json.dumps(row["detail_json"], default=str)
    upsert(int360_verdict_snapshot, "verdict_key", row)


def verdicts(business_date: str | None = None, dag_id: str | None = None, days: int | None = None) -> list[dict]:
    with db.engine().connect() as c:
        q = select(int360_verdict_snapshot)
        if business_date:
            q = q.where(int360_verdict_snapshot.c.business_date == business_date)
        if dag_id:
            q = q.where(int360_verdict_snapshot.c.dag_id == dag_id)
        if days:
            since = (datetime.utcnow() - timedelta(days=days)).date().isoformat()
            q = q.where(int360_verdict_snapshot.c.business_date >= since)
        rows = _rows(c.execute(q.order_by(int360_verdict_snapshot.c.business_date.desc())))
    for r in rows:
        dj = r.pop("detail_json", None)
        try:
            r["detail"] = json.loads(dj) if dj else {}
        except ValueError:
            r["detail"] = {}
    return rows


def save_rollup(r: dict) -> None:
    upsert(int360_rollup_daily, "rollup_key", {**r, "rollup_key": f"{r['business_date']}:{r['channel']}", "computed_at": db.now()})


def rollups(days: int = 31, business_date: str | None = None) -> list[dict]:
    with db.engine().connect() as c:
        q = select(int360_rollup_daily)
        if business_date:
            q = q.where(int360_rollup_daily.c.business_date == business_date)
        else:
            q = q.where(int360_rollup_daily.c.business_date >= (datetime.utcnow() - timedelta(days=days)).date().isoformat())
        return _rows(c.execute(q.order_by(int360_rollup_daily.c.business_date.desc(), int360_rollup_daily.c.channel)))


# ---------------------------------------------------------------- alerts (ST-3)
def raise_alert(kind: str, dag_id: str | None, business_date: str | None, severity: str, message: str, what: str = "", sent_to: str = "log") -> dict | None:
    """Insert once per key; returns the row when newly raised, None when it was already open."""
    key = f"{kind}:{dag_id or ''}:{business_date or ''}{(':' + what) if what else ''}"[:300]
    with db.engine().begin() as c:
        ex = c.execute(select(int360_alert_log).where(int360_alert_log.c.alert_key == key)).first()
        if ex and ex._mapping.get("cleared_at") is None:
            return None
        row = {"alert_key": key, "kind": kind, "dag_id": dag_id, "business_date": business_date, "severity": severity, "message": message[:1000],
               "sent_to": sent_to[:200], "raised_at": db.now(), "cleared_at": None}
        if ex:
            c.execute(int360_alert_log.update().where(int360_alert_log.c.alert_key == key).values(**{k: v for k, v in row.items() if k != "alert_key"}))
        else:
            c.execute(int360_alert_log.insert().values(**row))
    return row


def clear_alerts(kind: str, dag_id: str | None, business_date: str | None) -> int:
    with db.engine().begin() as c:
        res = c.execute(int360_alert_log.update().where(and_(int360_alert_log.c.kind == kind, int360_alert_log.c.dag_id == dag_id,
                                                              int360_alert_log.c.business_date == business_date, int360_alert_log.c.cleared_at.is_(None)))
                        .values(cleared_at=db.now()))
        return res.rowcount or 0


def alerts(open_only: bool = True, days: int = 31) -> list[dict]:
    with db.engine().connect() as c:
        q = select(int360_alert_log).where(int360_alert_log.c.raised_at >= db.now() - timedelta(days=days))
        if open_only:
            q = q.where(int360_alert_log.c.cleared_at.is_(None))
        return _rows(c.execute(q.order_by(int360_alert_log.c.raised_at.desc())))


# ---------------------------------------------------------------- saved views (ST-4)
def save_view(name: str, query: str, owner: str = "") -> str:
    vid = uuid.uuid4().hex[:32]
    with db.engine().begin() as c:
        c.execute(int360_saved_view.insert().values(view_id=vid, name=name[:120], query=query[:1000], owner=owner[:100], created_at=db.now()))
    return vid


def views(owner: str | None = None) -> list[dict]:
    with db.engine().connect() as c:
        q = select(int360_saved_view)
        if owner:
            q = q.where(int360_saved_view.c.owner == owner)
        return _rows(c.execute(q.order_by(int360_saved_view.c.created_at.desc())))


# ---------------------------------------------------------------- lineage
def save_lineage(built: dict) -> dict:
    """Replace the rows for this manifest hash with the build's nodes and edges."""
    h = built["manifest_hash"]
    models = built.get("models") or {}
    with db.engine().begin() as c:
        for t in (i360_lineage_edge, i360_lineage_node, i360_lineage_manifest):
            c.execute(t.delete().where(t.c.manifest_hash == h))
        for n in built["nodes"]:
            m = models.get(n.get("model")) or {}
            c.execute(i360_lineage_node.insert().values(
                node_key=f"{h}|{n['id']}"[:500], manifest_hash=h, node_id=n["id"][:450], stage=n.get("stage"), table_name=str(n.get("table") or "")[:200],
                column_name=str(n.get("column") or "")[:200], model_uid=str(n.get("model") or "")[:400], model_name=str(m.get("name") or "")[:200],
                resource_type=m.get("resource_type"), required=1 if n.get("column") in (m.get("required") or []) else 0,
                tests_json=json.dumps((m.get("tests") or {}).get(n.get("column")) or [])))
        for e in built["edges"]:
            c.execute(i360_lineage_edge.insert().values(
                edge_key=f"{h}|{e['from']}|{e['to']}|{e['kind']}"[:950], manifest_hash=h, from_id=e["from"][:450], to_id=e["to"][:450], kind=e.get("kind"),
                label=str(e.get("label") or "")[:100], transform=str(e.get("transform") or "")[:200], model_uid=str(e.get("model") or "")[:400],
                expression=(str(e.get("expression") or "")[:1000] or None)))
        summary = {str(m.get("name") or uid.split(".")[-1]): {"uid": uid, "tags": m.get("tags") or [], "fqn": m.get("fqn") or [], "stage": m.get("stage"), "sublayer": m.get("sublayer") or "", "table": m.get("table"), "schema": m.get("schema"),
                                                                "resource_type": m.get("resource_type"), "depends_on": m.get("depends_on") or [], "columns": m.get("columns") or [], "required": m.get("required") or [],
                                                                "tests": m.get("tests") or {}, "unresolved": m.get("unresolved"), "doc": m.get("doc") or {}, "logic": m.get("logic")}
                   for uid, m in models.items() if m.get("resource_type") in ("model", "seed", "snapshot", "source")}
        c.execute(i360_lineage_manifest.insert().values(manifest_hash=h, dag_id=built.get("dag_id") or None, built_at=db.now(), models=len(models),
                                                        columns=len(built["nodes"]), edges=len(built["edges"]), unresolved_json=json.dumps(built.get("unresolved") or {}),
                                                        models_json=json.dumps(summary)))
    return {"manifest_hash": h, "models": len(models), "columns": len(built["nodes"]), "edges": len(built["edges"]), "unresolved": len(built.get("unresolved") or {})}


def lineage_manifests() -> list[dict]:
    with db.engine().connect() as c:
        rows = _rows(c.execute(select(i360_lineage_manifest).order_by(i360_lineage_manifest.c.built_at.desc())))
    for r in rows:
        try:
            r["unresolved"] = json.loads(r.pop("unresolved_json") or "{}")
        except ValueError:
            r["unresolved"] = {}
        try:
            r["models_by_name"] = json.loads(r.pop("models_json", None) or "{}")
        except ValueError:
            r["models_by_name"] = {}
    return rows


def latest_manifest(dag_id: str | None = None) -> dict | None:
    rows = lineage_manifests()
    if dag_id:
        mine = [r for r in rows if r.get("dag_id") == dag_id]
        if mine:
            return mine[0]
    return rows[0] if rows else None


def lineage_graph(manifest_hash: str) -> tuple[list[dict], list[dict]]:
    with db.engine().connect() as c:
        ns = _rows(c.execute(select(i360_lineage_node).where(i360_lineage_node.c.manifest_hash == manifest_hash)))
        es = _rows(c.execute(select(i360_lineage_edge).where(i360_lineage_edge.c.manifest_hash == manifest_hash)))
    nodes = []
    for n in ns:
        try:
            tests = json.loads(n.get("tests_json") or "[]")
        except ValueError:
            tests = []
        nodes.append({"id": n["node_id"], "stage": n["stage"], "table": n["table_name"], "column": n["column_name"], "model": n["model_uid"], "model_name": n["model_name"],
                      "resource_type": n["resource_type"], "required": bool(n.get("required")), "tests": tests, "type": None, "length": None, "status": "mapped"})
    edges = [{"from": e["from_id"], "to": e["to_id"], "kind": e["kind"], "label": e["label"] or "", "transform": e["transform"] or "", "model": e["model_uid"],
              "expression": e.get("expression") or ""} for e in es]
    return nodes, edges


def counts() -> dict:
    from sqlalchemy import func
    with db.engine().connect() as c:
        return {t.name: c.execute(select(func.count()).select_from(t)).scalar() for t in (i360_run, i360_task, i360_test, i360_event, i360_note, int360_verdict_snapshot, int360_rollup_daily, int360_alert_log)}


# ------------------------------------------------------------------ data point lookups: the audit of every look at a value
def record_lookup(user_id: str, dataset: str, business_date: str | None, business_key: str, tables: str, result_count: int | None,
                  decision: str, client: str = "") -> str:
    import uuid
    lid = uuid.uuid4().hex[:32]
    with db.engine().begin() as c:
        c.execute(i360_value_lookup.insert().values(lookup_id=lid, user_id=str(user_id or "")[:100], at=db.now(), dataset=str(dataset or "")[:40],
                                                   business_date=(business_date or None), business_key=str(business_key or "")[:400],
                                                   tables=str(tables or "")[:400], result_count=result_count, decision=str(decision)[:20],
                                                   client=str(client or "")[:100]))
    return lid


def lookups(days: int = 31, user_id: str | None = None, limit: int = 500) -> list[dict]:
    with db.engine().connect() as c:
        q = select(i360_value_lookup).where(i360_value_lookup.c.at >= db.now() - timedelta(days=days))
        if user_id:
            q = q.where(i360_value_lookup.c.user_id == user_id)
        return _rows(c.execute(q.order_by(i360_value_lookup.c.at.desc()).limit(limit)))


def backfill_dates(dag_id: str | None, dates: list[str]) -> set:
    """The business dates in `dates` that a collection tagged as backfilled (a correction of kind backfill), for the pipeline."""
    if not dates:
        return set()
    with db.engine().connect() as c:
        q = select(i360_correction.c.business_date).where(i360_correction.c.kind == "backfill", i360_correction.c.business_date.in_(dates))
        if dag_id:
            q = q.where(i360_correction.c.dag_id == dag_id)
        return {r[0] for r in c.execute(q)}


def purge_empty_corrections() -> int:
    """Delete file corrections that record no change (same status, same retry, same error code): an earlier comparison treated an
    empty error code and a missing one as different and wrote one per file per collection. Idempotent."""
    from sqlalchemy import func
    t = i360_correction
    with db.engine().begin() as c:
        res = c.execute(t.delete().where(t.c.kind == "corrected_file", t.c.before_status == t.c.after_status, t.c.before_retry == t.c.after_retry,
                                         func.coalesce(t.c.before_error_code, "") == func.coalesce(t.c.after_error_code, "")))
        n = res.rowcount or 0
    if n:
        GENERATION[0] += 1
    return n
