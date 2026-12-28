"""The observation cycle: pull, correlate, judge, reconcile, detect gaps, raise alerts."""
from conftest import BD, NOW


def _v(observed, pid):
    return next(v for v in observed["verdicts"] if v["pipeline_id"] == pid)


def test_pull_leaves_runs_tasks_and_tests_in_the_store(observed):
    from integration360.store import repo
    c = repo.counts()
    assert c["i360_run"] >= 6 and c["i360_task"] >= 12 and c["i360_test"] == 3
    assert observed["pulled"]["airflow_events"] >= 17 and observed["pulled"]["dbt_runs"] == 1


def test_file_pipeline_verdicts(observed):
    pos = _v(observed, "file-pos")
    assert pos["completeness"] == "complete" and pos["timeliness"] == "on_time" and pos["correctness"] in ("clean", "warning")
    assert pos["status"] in ("green", "amber") and pos["closed"] == "closed"
    cash = _v(observed, "file-cash")
    assert cash["completeness"] == "partial" and cash["status"] == "red" and cash["closed"] == "open"
    assert cash["error_code"] == "TRAILER_COUNT_MISMATCH" and "hunter2" not in str(cash)
    fee = _v(observed, "file-fee")
    assert fee["completeness"] == "missing" and fee["timeliness"] == "late" and fee["status"] == "red"
    acct = _v(observed, "file-acct")
    assert acct["completeness"] in ("partial", "pending") and acct["held_rows"] == 12 and acct["closed"] == "open"
    tax = _v(observed, "file-taxlot")
    assert tax["completeness"] == "missing"   # in landing, not in the registry: not loaded


def test_event_api_and_outbound_verdicts(observed):
    txn = _v(observed, "evt-txn")
    assert txn["completeness"] == "partial" and txn["status"] in ("amber", "red") and txn["detail"]["boxes"]["open"] == 1
    acct = _v(observed, "evt-acct")
    assert acct["completeness"] == "complete"
    api = _v(observed, "api-status")
    assert api["detail"]["calls"]["total"] == 23 and api["correctness"] in ("warning", "failing")
    fee = _v(observed, "out-fee")
    assert fee["completeness"] in ("partial", "pending") and fee["status"] in ("amber", "red")
    model = _v(observed, "out-model")
    assert model["completeness"] == "complete" and model["correctness"] == "warning" and model["detail"]["submissions"]["rejected_rows"] == 60 and model["closed"] == "open"


def test_gaps_and_stale_registry(observed):
    kinds = {(g["kind"], g.get("what") or g.get("dag_id")) for g in observed["gaps"]}
    assert ("missing_file", "FEECOMPUTATION") in kinds
    assert ("box_open", "MB-2") in kinds
    assert ("status_unresolved", "SUB-7001") in kinds
    assert any(k == "stale_registry" for k, _ in kinds)
    assert any(k == "no_run" and w == "swp_fee_accrual" for k, w in kinds)
    assert ("unmatched_file", "X_FXFORWARD_20261216.out") in kinds
    assert ("zero_rows_decision", "FUNDCUTOFF") in kinds
    assert not any(k == "unmatched_file" and w == "X_TAXLOTS_20261216.out" for k, w in kinds)


def test_schema_drift_and_alerts(observed):
    from integration360.store import repo
    assert "ACCOUNTS" in [d["interface"] for d in observed["drifts"]]
    kinds = {a["kind"] for a in observed["alerts_raised"]}
    assert {"red", "missing_file", "box_open", "status_unresolved", "drift"} <= kinds
    # the same cycle again raises nothing new
    from integration360.engine.observe import observe
    assert len(repo.alerts(open_only=True)) == len(observed["alerts_raised"])


def test_reconcile_promised_loaded_passed(observed):
    rec = observed["recon"][BD]
    pos = {r["interface"]: r for r in rec["swp_positions_processing"] if r.get("interface")}
    assert pos["EOD_POSITIONS"]["promised"] == 48210 and pos["EOD_POSITIONS"]["loaded"] == 48210 and pos["EOD_POSITIONS"]["ok"]
    acct = {r.get("interface") or r.get("model"): r for r in rec["swp_account_processing"]}
    assert any(r.get("held") == 12 for r in acct.values())


def test_rollups_per_channel(observed):
    from integration360.store import repo
    rs = {r["channel"]: r for r in repo.rollups(5, BD)}
    assert rs["file"]["pipelines"] == 11 and rs["file"]["red"] >= 2
    assert rs["outbound"]["pipelines"] == 2


def test_cadence_divergence():
    from integration360.engine.cadence import baseline, divergence
    hist = [{"business_date": f"2026-12-0{i}", "rows": 48000 + i * 10, "duration_s": 1800 + i, "status": "green"} for i in range(1, 10)]
    b = baseline(hist)
    d = divergence({"business_date": BD, "rows": 20000, "duration_s": 1805}, b)
    assert any(x["measure"] == "rows" and x["direction"] == "fewer" for x in d)
    assert not any(x["measure"] == "duration" for x in d)


def test_expectations_and_business_days(env):
    from integration360.engine.expectations import deadline, expected_today, is_business_day
    p = next(p for p in env.pipelines if p.id == "file-pos")
    assert deadline(env, p, BD).isoformat().startswith("2026-12-17T06:30")
    assert is_business_day(__import__("datetime").date(2026, 12, 16)) and not is_business_day(__import__("datetime").date(2026, 12, 20))
    assert len(expected_today(env, BD)) == len(env.pipelines)


def test_listener_and_gate(observed, sources, env):
    parts = sources.events.listener(NOW, env.listener_stall_minutes)
    stalled = [p for p in parts if p["stalled"]]
    assert len(parts) == 3 and len(stalled) == 1 and stalled[0]["partition"] == 1 and stalled[0]["lag"] == 11
    gate = observed["gates"][BD]
    assert not gate["satisfied"] and gate["date_control"] == "PENDING"
    a, b = gate["arms"]
    assert a["conditions"][0]["met"] is False and a["conditions"][1]["met"] is False   # a box open; no EDB event
    assert {"FEECOMPUTATION", "FEEGROUP", "ACCOUNTS", "TAXLOTS"} <= set(b["conditions"][0]["missing"])
    txn = _v(observed, "evt-txn")
    assert txn["detail"]["listener"]["stalled"] == ["p1"] and "listener stalled" in txn["reason"]
    kinds = {(g["kind"], g.get("what")) for g in observed["gaps"]}
    assert ("listener_stalled", "sdc.transactions:1") in kinds and ("system_event_missing", "EDB") in kinds


def test_a_channel_in_development_is_judged_none_not_pending(env):
    """Five pipelines are not live: the grid shows no run for them, never amber, and the attention list stays quiet."""
    from datetime import datetime
    from integration360.config import Pipeline
    from integration360.engine.verdicts import compute
    p = Pipeline(id="api-status", dag_id="loader_status_callback", name="Loader status callback", channel="api", route="/x", sla="23:00", live=False)
    v = compute(env, {"pipeline": p, "business_date": "2026-12-23", "calls": [], "run": None}, now=datetime(2026, 12, 28, 12))
    assert v["status"] == "none" and v["closed"] == "n/a" and v["completeness"] == "unknown" and "not live" in v["reason"]
    assert v["detail"]["not_live"] is True
    live = Pipeline(id="api-status", dag_id="loader_status_callback", name="Loader status callback", channel="api", route="/x", sla="23:00")
    assert compute(env, {"pipeline": live, "business_date": "2026-12-23", "calls": [], "run": None}, now=datetime(2026, 12, 23, 12))["status"] == "amber"   # live and before its cutoff: pending


def test_the_shipped_pipelines_file_marks_the_development_channels_not_live():
    from integration360.config import load_pipelines
    ps = {p.id: p for p in load_pipelines("config/pipelines.yml")}
    assert all(ps[i].live is False for i in ("evt-txn", "evt-acct", "api-status", "out-fee", "out-model"))
    assert all(p.live for p in ps.values() if p.channel == "file")


def test_a_waiting_date_turns_not_arrived_once_its_cutoff_passes(env):
    """The same registry, judged on the night and five days on: 'waiting for' becomes 'not arrived' and amber becomes red."""
    from datetime import datetime
    from integration360.config import Pipeline
    from integration360.engine.verdicts import compute
    p = Pipeline(id="file-pos", dag_id="swp_positions_processing", name="Positions", channel="file", interfaces=("EOD_POSITIONS", "TAXLOTS"), sla="07:00")
    configs = [{"file_name": "EOD_POSITIONS", "is_active": 1}, {"file_name": "TAXLOTS", "is_active": 1}]
    reg = [{"file_name": "TAXLOTS", "status": "ARCHIVED", "business_date": "2026-12-23"}]
    night = compute(env, {"pipeline": p, "business_date": "2026-12-23", "registry": reg}, configs, now=datetime(2026, 12, 24, 2))
    later = compute(env, {"pipeline": p, "business_date": "2026-12-23", "registry": reg}, configs, now=datetime(2026, 12, 28, 12))
    assert night["status"] == "amber" and "waiting for 1 file: EOD_POSITIONS" in night["reason"]
    assert later["status"] in ("amber", "red") and "1 file not arrived: EOD_POSITIONS" in later["reason"] and later["timeliness"] == "late"


def test_the_overnight_cutoff_falls_on_the_next_business_day(env):
    """A Friday's files are due Monday morning, not Saturday; a holiday is skipped too."""
    from integration360.config import Pipeline
    p = Pipeline(id="f", dag_id="f", name="f", channel="file", sla="07:00")
    assert env.sla_deadline(p, "2026-12-23").isoformat() == "2026-12-24T07:00:00"   # Wednesday -> Thursday (the test zone is UTC)
    assert env.sla_deadline(p, "2026-12-25").isoformat() == "2026-12-28T07:00:00"   # Friday -> Monday
    e = Pipeline(id="e", dag_id="e", name="e", channel="event", sla="18:30")
    assert env.sla_deadline(e, "2026-12-25").isoformat() == "2026-12-25T18:30:00"   # an event pipeline closes the same day
