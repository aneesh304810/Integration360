"""Each adapter reads one source and returns counts, states, codes and identifiers, never row values."""
from datetime import datetime

from conftest import BD, NOW


def test_control_reader_configs_registry_and_stale(sources):
    cfg = sources.control.configs()
    assert {c["file_name"] for c in cfg} >= {"EOD_POSITIONS", "FEECOMPUTATION", "TAXLOTS"}
    reg = sources.control.registry(BD)
    by = {r["file_name"]: r for r in reg}
    assert by["EOD_POSITIONS"]["status"] == "ARCHIVED" and by["EOD_POSITIONS"]["raw_row_count"] == 48210
    assert by["RECCASHACTIVITIES"]["error_code"] == "TRAILER_COUNT_MISMATCH"
    # free text from the registry is redacted before it leaves the adapter
    d = by["RECCASHACTIVITIES"]["error_detail"]
    assert "hunter2" not in d and "db01" not in d and "15204" in d
    stale = sources.control.stale(90, NOW)
    assert [r["file_name"] for r in stale] == ["ACCOUNTS"]
    assert sources.control.date_control(BD)["status"] == "PENDING"


def test_hub_reader_counts_and_reasons(sources):
    h = sources.hub.held("stg_account", BD)
    assert h["total_rows"] == 12000 and h["held_rows"] == 12
    assert h["reasons"] == [{"code": "MISSING_ACCOUNT_BASE_CURRENCY", "count": 12}]
    assert sources.hub.held("stg_eod_positions", BD)["held_rows"] == 0


def test_hub_bad_rows_allowlists_identifiers(sources):
    r = sources.hub.bad_rows("stg_account", "raw_accounts", BD, ["ACCOUNT_BASE_CURRENCY"], 10)
    assert r["bad_rows"] == 12 and r["rows"][0]["file_row_number"] == 4411
    import pytest
    with pytest.raises(ValueError):
        sources.hub.bad_rows("stg_account; drop table x", "raw_accounts", BD, [], 10)
    with pytest.raises(ValueError):
        sources.hub.bad_rows("stg_account", "raw_accounts", BD, ["a b"], 10)


def test_loader_status_precedence(sources):
    subs = {s["submission_id"]: s for s in sources.loaders.submissions(BD, NOW)}
    # the poll (rank 3) outranks the callback (rank 1): 60 rejected, not 0
    assert subs["SUB-7002"]["terminal"] and subs["SUB-7002"]["rejected"] == 60 and subs["SUB-7002"]["winning_source"] == "poll"
    assert not subs["SUB-7001"]["terminal"] and subs["SUB-7001"]["observations"] == 0 and subs["SUB-7001"]["age_min"] > 60


def test_event_reader_boxes(sources):
    boxes = sources.events.boxes(BD, NOW)
    open_ = [b for b in boxes if b["status"] == "OPEN"]
    assert len(boxes) == 3 and len(open_) == 1 and open_[0]["gaps"] == 2 and open_[0]["open_minutes"] > 60


def test_gateway_reader_and_stats(sources):
    from integration360.adapters import gateway_stats
    calls = sources.gateway.calls(BD)
    st = gateway_stats(calls)
    assert st["calls"] == 23 and st["rejected"] == 2 and st["routes"][0]["route"].endswith("/{id}/status")
    one = sources.gateway.calls(BD, "/integration/v1/submissions/{id}/status")
    assert len(one) == 23
    denied = [c for c in calls if c["outcome"] == "DENIED"]
    assert denied and denied[0]["http"] == 401


def test_schema_registry_drift(sources):
    from integration360.adapters import drift
    cs = {c["interface"]: c for c in sources.registry.contracts()}
    d = drift(cs["ACCOUNTS"], sources.control.raw_columns("RAW_ACCOUNTS"))
    assert d["missing_in_raw"] == ["SERVICE_TIER"] and d["extra_in_raw"] == ["LEGACY_FLAG"]
    assert drift(cs["EOD_POSITIONS"], cs["EOD_POSITIONS"]["columns"]) is None


def test_landing_reader_reads_trailer_only(sources):
    files = sources.landing.files()
    assert files[0]["file"] == "X_FXFORWARD_20261216.out" and files[1]["business_date"] == "2026-12-16" and files[1]["trailer_count"] == 2
    assert "r1" not in str(files)


def test_airflow_reader_pulls_runs_tasks_and_one_error_line(sources):
    evs = sources.airflow.pull(datetime(2026, 12, 1))
    runs = [e for e in evs if e["kind"] == "run"]
    tasks = [e for e in evs if e["kind"] == "task"]
    assert len(runs) == 5 and len(tasks) >= 12
    failed = next(t for t in tasks if t["dag_id"] == "swp_cash_processing" and t["state"] == "failed")
    assert "TRAILER_COUNT_MISMATCH" in (failed["error"] or "")


def test_dbt_reader_finds_artifacts(sources):
    payloads = sources.dbt.pull()
    assert len(payloads) == 1 and payloads[0]["dag_id"] == "swp_positions_processing" and payloads[0]["business_date"] == BD
    assert "nodes" in payloads[0]["manifest"]


def test_error_taxonomy_classes():
    from integration360.adapters import classify, taxonomy
    assert classify("TRAILER_COUNT_MISMATCH", "loader")["cls"] == "reject"
    assert classify("MISSING_ACCOUNT_BASE_CURRENCY", "dq")["cls"] == "hold"
    assert classify("RAW_LOAD_FAILED", "loader")["cls"] == "technical"
    assert classify("401", "gateway")["cls"] == "technical" and classify("418", "gateway")["cls"] == "reject"
    assert len(taxonomy()) >= 13


def test_services_redact_and_normalise():
    from integration360.services.redactor import redact
    from integration360.services.status_normalizer import normalize
    from integration360.services.status_precedence import resolve
    s = redact("ORA-12541 at host db01.example.internal:1521/svc user=svc_loader password=hunter2 mail ops@example.com id 1234567890")
    for bad in ("db01.example.internal", "hunter2", "ops@example.com", "1234567890"):
        assert bad not in s
    assert "ORA-12541" in s
    assert normalize("airflow", "upstream_failed") == "skipped" and normalize("dbt", "warn") == "warning" and normalize("loader", "QUARANTINED") == "failed"
    win = resolve([{"source": "callback", "status": "ACCEPTED", "at": 1}, {"source": "poll", "status": "PROCESSED", "at": 2}])
    assert win["status"] == "PROCESSED"
