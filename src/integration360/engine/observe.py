"""The observation cycle: pull what the pull-mode sources have, read every source
for each business date in scope, correlate, compute the verdicts, the
reconciliation, the gaps, the divergences and the drift, store the snapshots
and the rollups, and raise or clear alerts. One function, called by the
scheduler and by the CLI."""
from __future__ import annotations

import logging
from datetime import date, datetime, timedelta

from ..adapters import Sources, configs_from_contracts, drift as schema_drift
from ..config import Settings, settings
from ..ingest.write import ingest_airflow, ingest_dbt
from ..services.correlation import correlate
from ..store import repo
from . import alerts as alert_eval
from .cadence import baseline, divergence
from .gaps import detect
from .gate import evaluate as gate_eval
from .rollups import rollup
from .summary import history
from .verdicts import compute

log = logging.getLogger("integration360.observe")


def business_dates(today: date | None = None, back: int = 1) -> list[str]:
    """Today and the previous `back` business days (weekdays)."""
    d = today or datetime.utcnow().date()
    out = []
    while len(out) < back + 1:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d -= timedelta(days=1)
    return list(reversed(out))


def pull(src: Sources, since: datetime, progress=None) -> dict:
    """Pull mode: Airflow over its API, dbt from its artifacts. Push mode leaves nothing to do here.
    `progress(stage, info)` hears "pulling" before each source and "pulled_source" after it."""
    tell = progress or (lambda stage, info: None)
    n_air = n_dbt = 0
    run_dates: set[str] = set()
    if src.airflow.available:
        tell("pulling", {"source": "airflow"})
        evs = src.airflow.pull(since)
        tell("pulling", {"source": "airflow", "fetched": len(evs), "writing": True})
        for i, ev in enumerate(evs):
            if i and i % 200 == 0:
                tell("pulling", {"source": "airflow", "fetched": len(evs), "written": i})
            try:
                ingest_airflow(ev); n_air += 1
                bd = str(ev.get("business_date") or "")
                if len(bd) == 8 and bd.isdigit():
                    bd = f"{bd[:4]}-{bd[4:6]}-{bd[6:]}"
                if len(bd) == 10:
                    run_dates.add(bd)
            except ValueError:
                continue
        tell("pulled_source", {"source": "airflow", "n": n_air, "reason": (getattr(src.airflow, "reason", "") or "") if not n_air else ""})
    if src.dbt.available:
        tell("pulling", {"source": "dbt"})
        for payload in src.dbt.pull(since):
            try:
                ingest_dbt(payload); n_dbt += 1
            except ValueError:
                continue
    n_spl = 0
    if src.splunk.available:
        from ..ingest import ingest_events
        items = src.splunk.pull(since)
        if items:
            n_spl = ingest_events(items, source="splunk").get("new", 0)
    n_arc = 0
    if src.archive.available:
        from ..ingest import ingest_events
        lines = src.archive.lines(since)
        if lines:
            n_arc = ingest_events(lines, source="archive").get("new", 0)
    n_man = 0
    if src.dbt.available:
        from ..lineage import build_from_manifest, manifest_hash
        known = {m["manifest_hash"] for m in repo.lineage_manifests()}
        for m in src.dbt.manifests():
            if manifest_hash(m["manifest"]) in known:
                continue
            try:
                repo.save_lineage(build_from_manifest(m["manifest"], m.get("catalog"), m["dag_id"]))
                n_man += 1
            except Exception as e:  # noqa: BLE001
                log.warning("lineage build failed for %s: %s", m["dag_id"], type(e).__name__)
    return {"airflow_events": n_air, "dbt_runs": n_dbt, "manifests": n_man, "splunk_events": n_spl, "archive_events": n_arc, "run_dates": sorted(run_dates)}


def observe(src: Sources, dates: list[str], s: Settings | None = None, now: datetime | None = None, raise_alerts: bool = True) -> dict:
    s = s or settings()
    now = now or datetime.utcnow()
    runs, tasks, tests = repo.recent(max(3, len(dates) + 2))
    configs = src.control.configs() if src.control.available else []
    if not configs and src.registry.available:
        configs = configs_from_contracts(src.registry.contracts())   # the registry stands in for FILE_SCHEMA_CONFIG
    stale = src.control.stale(s.stale_minutes, now) if src.control.available else []
    all_verdicts, all_gaps, all_div, all_recon, all_gates = [], [], [], {}, {}
    all_corrections: list[dict] = []
    for bd in dates:
        registry = src.control.registry(bd) if src.control.available else []
        subs = src.loaders.submissions(bd, now) if src.loaders.available else []
        boxes = src.events.boxes(bd, now) if src.events.available else []
        calls = src.gateway.calls(bd) if src.gateway.available else []
        listener = src.events.listener(now, s.listener_stall_minutes) if src.events.available else []
        sys_events = src.events.system_events(bd) if src.events.available else []
        gate = gate_eval(s, bd, boxes, sys_events, configs, registry, src.control.date_control(bd) if src.control.available else None)
        held, staging, seen_models = [], [], set()
        if src.hub.available:
            for p in s.pipelines:
                for m in p.staging:
                    if m.lower() in seen_models:      # two pipelines may share a staging model; read it once
                        continue
                    seen_models.add(m.lower())
                    h = src.hub.held(m, bd)
                    if h:
                        staging.append(h)
                    if h and h.get("held_rows"):
                        held.append(h)
        marts, inter = {}, {}
        if src.target.available:
            for p in s.pipelines:
                if p.marts:
                    marts[p.id] = src.target.counts(p.marts, bd)
        if src.intermediate.available:
            for p in s.pipelines:
                if p.intermediate:
                    inter[p.id] = src.intermediate.counts(p.intermediate, bd)
        contexts = [correlate(p, bd, runs=runs, tasks=tasks, tests=tests, registry=registry, held=held, submissions=subs, boxes=boxes, calls=calls,
                              listener=listener, system_events=sys_events, gate=gate, marts=marts.get(p.id), intermediate=inter.get(p.id), settings=s) for p in s.pipelines]
        for ctx in contexts:
            mine = {m.lower() for m in ctx["pipeline"].staging}
            ctx["staging"] = [h for h in staging if str(h.get("model") or "").lower() in mine]
        all_gates[bd] = gate
        # backfills and corrections: the registry rows against their last observed state, and reruns of the date's DAGs
        from .corrections import detect_files, detect_reruns, detect_restatements
        dag_for = lambda fn, _s=s: next((p.dag_id for p in _s.pipelines if fn in {i.upper() for i in p.interfaces}), None)  # noqa: E731
        try:
            all_corrections += detect_files(bd, registry, dag_for, now) + detect_reruns(bd, runs, now)
            for p in s.pipelines:
                all_corrections += detect_restatements(bd, p, src.intermediate, src.target, now, registry=registry)
        except Exception as e:  # noqa: BLE001
            log.warning("corrections not detected for %s: %s", bd, type(e).__name__)
        verdicts = [compute(s, ctx, configs, now) for ctx in contexts]
        for v in verdicts:
            repo.save_verdict(v)
            repo.record_verdict_history(v, now)
        for r in rollup(verdicts, bd):
            repo.save_rollup(r)
        from .reconciler import reconcile
        all_recon[bd] = {}
        for ctx in contexts:
            rows = reconcile(ctx)
            p_ = ctx["pipeline"]
            all_recon[bd][p_.id] = rows
            all_recon[bd].setdefault(p_.dag_id, rows)      # by dag id too, for callers that know only the DAG (first pipeline wins on a shared DAG)
            if rows:
                repo.record_recon_history(p_.dag_id, bd, rows, now, pipeline_id=p_.id)
        landing = src.landing.files() if src.landing.available else []
        all_gaps += detect(s, bd, contexts, configs, stale if bd == dates[-1] else [], now, landing=landing, registry=registry)
        all_verdicts += verdicts
    # divergence against each pipeline's own history
    hist = history(runs, tasks, tests, verdicts=repo.verdicts(days=45))
    for v in all_verdicts:
        rows = hist.get(v["dag_id"]) or []
        today = next((r for r in rows if r.get("business_date") == v["business_date"]), None)
        th = s.thresholds
        base = baseline([r for r in rows if r.get("business_date") != v["business_date"]], n=int(th["baseline_dates"]))
        if today:
            for d in divergence(today, base, k=float(th["divergence_mads"]), min_dates=int(th["minimum_baseline_dates"])):
                all_div.append({**d, "dag_id": v["dag_id"], "business_date": v["business_date"],
                                "message": f"{v.get('pipeline_id') or v['dag_id']}: {d['measure']} {d['today']} against usual {d['usual']} ({d['direction']})"})
    # schema drift: the RAW table against the current contract
    drifts = []
    if src.registry.available and src.control.available:
        for c in src.registry.contracts():
            if c.get("raw_table"):
                d = schema_drift(c, src.control.raw_columns(c["raw_table"]))
                if d:
                    drifts.append(d)
    raised = alert_eval.evaluate(all_verdicts, all_gaps, all_div, drifts) if raise_alerts else []
    out = {"dates": dates, "verdicts": all_verdicts, "gaps": all_gaps, "divergences": all_div, "drifts": drifts, "alerts_raised": raised, "recon": all_recon, "gates": all_gates,
           "corrections": all_corrections, "sources": src.status(), "computed_at": now.isoformat()}
    log.info("observed %s: %d verdicts, %d gaps, %d divergences, %d drifts, %d alerts", dates, len(all_verdicts), len(all_gaps), len(all_div), len(drifts), len(raised))
    return out
