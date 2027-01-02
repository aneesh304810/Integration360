"""One synthetic estate for every test: a fake Oracle (control schema, hub staging,
submission registry, micro-batches, gateway log), a fake Airflow REST API, a dbt
target folder on disk, and the service wired around them. Nothing here is real:
no host, owner, account or client value."""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

import logging

import httpx
import pytest

logging.getLogger("integration360.alerts").setLevel(logging.ERROR)   # the alert log is exercised, not read, in tests

BD = "2026-12-16"          # the business date under observation
NOW = datetime(2026, 12, 17, 11, 0, 0)   # 11:00 UTC the next morning: SLAs (06:30 local) have passed


@pytest.fixture()
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("I360_STORE_URL", f"sqlite:///{tmp_path}/i360.db")
    monkeypatch.setenv("I360_TIMEZONE", "UTC")
    monkeypatch.setenv("I360_OBSERVE_EVERY_S", "0")
    monkeypatch.setenv("I360_SCHEMA_REGISTRY_FILE", "config/schema_registry.yml")
    monkeypatch.setenv("I360_LANDING_FOLDER", str(tmp_path / "landing"))
    # the engine tests exercise every channel: the pipelines file with the in-development channels switched on
    import re as _re
    (tmp_path / "pipelines.yml").write_text(_re.sub(r"^    live: false\n", "", open("config/pipelines.yml").read(), flags=_re.M))
    monkeypatch.setenv("I360_PIPELINES_FILE", str(tmp_path / "pipelines.yml"))
    for k in ("I360_WEBHOOK_SECRET", "I360_INGEST_TOKEN", "I360_ORACLE_DSN", "I360_ORACLE_SCHEMA", "I360_STAGING_SCHEMA", "I360_RAW_SCHEMA", "I360_STAGING_DSN", "I360_STAGING_USER", "I360_TARGET_DSN", "I360_TARGET_USER", "I360_TARGET_SCHEMA", "I360_TARGET_WRITER", "AIRFLOW_API_URL", "I360_DBT_ARTIFACTS", "I360_GATEWAY_URL", "I360_ALERT_WEBHOOK"):
        monkeypatch.delenv(k, raising=False)
    from integration360.config import reset_settings, settings
    from integration360.store import db
    reset_settings()
    db.reset_engine(settings().store_url)
    (tmp_path / "landing").mkdir()
    (tmp_path / "landing" / "X_TAXLOTS_20261216.out").write_text("TAXLOT_ID|PORTFOLIO_ID|TRADE_DATE|INSTRUMENT_ID\nr1|p|d|i\nr2|p|d|i\nT|||2\n")
    # a vendor file nobody configured: the loader logs it and leaves it
    (tmp_path / "landing" / "X_FXFORWARD_20261216.out").write_text("A|B\n1|2\nT|1\n")
    yield settings()
    reset_settings()


def _ts(h, m=0, day=17):
    return datetime(2026, 12, day, h, m)


@pytest.fixture()
def tables():
    reg = [
        # positions: both files archived and reconciled
        {"file_registry_id": 101, "file_name": "EOD_POSITIONS", "src_file_name": "X_EOD_POSITIONS_20261216.out", "business_date": BD, "status": "ARCHIVED",
         "file_row_count": 48210, "trailer_row_count": 48210, "raw_row_count": 48210, "retry_count": 0, "error_code": None, "error_detail": None,
         "received_ts": _ts(4, 10), "validated_ts": _ts(4, 11), "load_start_ts": _ts(4, 11), "load_end_ts": _ts(4, 19), "archive_ts": _ts(4, 19)},
        {"file_registry_id": 102, "file_name": "EODPOSVALAGGR", "src_file_name": "X_EODPOSVALAGGR_20261216.out", "business_date": BD, "status": "ARCHIVED",
         "file_row_count": 3120, "trailer_row_count": 3120, "raw_row_count": 3120, "retry_count": 0, "error_code": None, "error_detail": None,
         "received_ts": _ts(4, 12), "validated_ts": _ts(4, 12), "load_start_ts": _ts(4, 12), "load_end_ts": _ts(4, 13), "archive_ts": _ts(4, 13)},
        # cash: one file quarantined on the trailer, the other archived
        {"file_registry_id": 103, "file_name": "RECCASHACTIVITIES", "src_file_name": "X_RECCASHACTIVITIES_20261216.out", "business_date": BD, "status": "QUARANTINED",
         "file_row_count": None, "trailer_row_count": None, "raw_row_count": None, "retry_count": 0, "error_code": "TRAILER_COUNT_MISMATCH",
         "error_detail": "Trailer count mismatch. File row count=15204, Trailer row count=15210 (user=svc_loader password=hunter2 host=db01.example.internal)",
         "received_ts": _ts(4, 30), "validated_ts": _ts(4, 31), "load_start_ts": None, "load_end_ts": None, "archive_ts": None},
        {"file_registry_id": 104, "file_name": "CUSTODYNOSTROPOSITIONS", "src_file_name": "X_CUSTODYNOSTROPOSITIONS_20261216.out", "business_date": BD, "status": "ARCHIVED",
         "file_row_count": 800, "trailer_row_count": 800, "raw_row_count": 800, "retry_count": 0, "error_code": None, "error_detail": None,
         "received_ts": _ts(4, 30), "validated_ts": _ts(4, 31), "load_start_ts": _ts(4, 31), "load_end_ts": _ts(4, 32), "archive_ts": _ts(4, 32)},
        # accounts: one file still LOADING since 03:00 (stale), the rest archived
        {"file_registry_id": 105, "file_name": "ACCOUNTS", "src_file_name": "X_ACCOUNTS_20261216.out", "business_date": BD, "status": "LOADING",
         "file_row_count": 12000, "trailer_row_count": 12000, "raw_row_count": None, "retry_count": 0, "error_code": None, "error_detail": None,
         "received_ts": _ts(3, 0), "validated_ts": _ts(3, 1), "load_start_ts": _ts(3, 1), "load_end_ts": None, "archive_ts": None},
    ] + [
        {"file_registry_id": 110 + i, "file_name": n, "src_file_name": f"X_{n}_20261216.out", "business_date": BD, "status": "ARCHIVED",
         "file_row_count": 100, "trailer_row_count": 100, "raw_row_count": 100, "retry_count": 0, "error_code": None, "error_detail": None,
         "received_ts": _ts(4), "validated_ts": _ts(4), "load_start_ts": _ts(4), "load_end_ts": _ts(4), "archive_ts": _ts(4)}
        for i, n in enumerate(["ACCOUNTOPTIONALFIELDS", "CLIENTS", "CLIENTACCOUNTLINK", "CONTACTDETAILS", "RELATIONSHIPS", "UPCOMING_ACTIVITIES"])
    ] + [
        # a feed that arrived empty and was rejected by the zero-row rule; nobody has decided whether it may be empty
        {"file_registry_id": 130, "file_name": "FUNDCUTOFF", "src_file_name": "X_FUNDCUTOFF_20261216.out", "business_date": BD, "status": "QUARANTINED",
         "file_row_count": 0, "trailer_row_count": 0, "raw_row_count": None, "retry_count": 0, "error_code": "ZERO_ROWS_NOT_ALLOWED", "error_detail": "File has zero data rows but ALLOW_ZERO_ROWS = 0",
         "received_ts": _ts(4, 40), "validated_ts": _ts(4, 40), "load_start_ts": None, "load_end_ts": None, "archive_ts": None},
    ]
    # fee files: none arrived (missing); TAXLOTS: not in the registry but sitting in landing
    cfg = [{"file_name": n, "file_name_pattern": rf"X_{n}_[0-9]{{8}}\.out", "target_raw_table": f"RAW_{n}", "delivery_frequency": "DAILY", "has_header": 1, "has_trailer": 1, "allow_zero_rows": 0, "is_active": 1}
           for n in ["EOD_POSITIONS", "EODPOSVALAGGR", "RECCASHACTIVITIES", "CUSTODYNOSTROPOSITIONS", "FEECOMPUTATION", "FEEGROUP", "FEEPACKAGERULE", "FEEPACKAGEUSAGE",
                     "ACCOUNTS", "ACCOUNTOPTIONALFIELDS", "CLIENTS", "CLIENTACCOUNTLINK", "CONTACTDETAILS", "RELATIONSHIPS", "UPCOMING_ACTIVITIES", "TAXLOTS", "FUNDCUTOFF"]]
    return {
        "FILE_SCHEMA_CONFIG": cfg,
        "FILE_REGISTRY": reg,
        # staging models: the same rows serve the count query and the reason query
        "STG_EOD_POSITIONS": [{"total_rows": 48210, "held_rows": 0, "code": "", "cnt": 0}],
        "STG_CASH_ACTIVITY": [{"total_rows": 800, "held_rows": 0, "code": "", "cnt": 0}],
        # the fake answers every query that names the table with the same rows, so the one row also serves the bad-rows join and its count
        "STG_ACCOUNT": [{"total_rows": 12000, "held_rows": 12, "code": "MISSING_ACCOUNT_BASE_CURRENCY", "cnt": 12,
                         "bad_rows": 12, "file_row_number": 4411, "file_registry_id": 105, "reason": "MISSING_ACCOUNT_BASE_CURRENCY", "account_base_currency": None}],
        "STG_CORPORATE_ACTION": [{"total_rows": 3120, "held_rows": 3, "code": "MISSING_ACTION_TYPE", "cnt": 3}],
        "SUBMISSION_STATUS": [
            {"submission_id": "SUB-7002", "status": "ACCEPTED", "source": "callback", "processed_count": 1240, "rejected_count": 0, "message_id": "m-1", "received_at": _ts(6, 10)},
            {"submission_id": "SUB-7002", "status": "PROCESSED", "source": "poll", "processed_count": 1180, "rejected_count": 60, "message_id": "m-2", "received_at": _ts(6, 40)},
        ],
        "SUBMISSION": [
            {"submission_id": "SUB-7001", "loader_type": "FEE_LOADER", "business_date": BD, "generated_at": _ts(6), "submitted_at": _ts(6, 5), "current_status": "SUBMITTED", "terminal": "N", "rows_sent": 8900},
            {"submission_id": "SUB-7002", "loader_type": "MODELALLOC_LOADER", "business_date": BD, "generated_at": _ts(6), "submitted_at": _ts(6, 2), "current_status": "PROCESSED", "terminal": "Y", "rows_sent": 1240},
        ],
        "MICRO_BATCH": [
            {"micro_batch_id": "MB-1", "topic": "sdc.transactions", "partition_no": 0, "business_date": BD, "status": "CLOSED", "event_count": 4200, "gap_count": 0, "first_sequence": 1, "last_sequence": 4200, "opened_at": _ts(9, day=16), "closed_at": _ts(9, 5, day=16), "error_detail": None},
            {"micro_batch_id": "MB-2", "topic": "sdc.transactions", "partition_no": 1, "business_date": BD, "status": "OPEN", "event_count": 3900, "gap_count": 2, "first_sequence": 1, "last_sequence": 3902, "opened_at": _ts(21, day=16), "closed_at": None, "error_detail": "sequence gap after 3117"},
            {"micro_batch_id": "MB-3", "topic": "sdc.accounts", "partition_no": 0, "business_date": BD, "status": "LOADED", "event_count": 310, "gap_count": 0, "first_sequence": 1, "last_sequence": 310, "opened_at": _ts(9, day=16), "closed_at": _ts(9, 5, day=16), "error_detail": None},
        ],
        "GATEWAY_LOG": [
            {"called_at": _ts(6, 11), "method": "POST", "route": "/integration/v1/submissions/SUB-7002/status", "caller": "loader-platform", "request_summary": "status=ACCEPTED rows=1240", "http_status": 202, "response_summary": "accepted", "latency_ms": 41, "decision": "ALLOW", "submission_id": "SUB-7002", "message_id": "m-1", "correlation_id": "c-1"},
            {"called_at": _ts(6, 12), "method": "POST", "route": "/integration/v1/submissions/SUB-7001/status", "caller": "loader-platform", "request_summary": "status=ACCEPTED", "http_status": 401, "response_summary": "token expired", "latency_ms": 9, "decision": "DENY", "submission_id": "SUB-7001", "message_id": "m-3", "correlation_id": "c-2"},
            {"called_at": _ts(6, 13), "method": "POST", "route": "/integration/v1/submissions/SUB-7001/status", "caller": "loader-platform", "request_summary": "status=ACCEPTED", "http_status": 422, "response_summary": "schema: rows must be integer", "latency_ms": 12, "decision": "REJECT", "submission_id": "SUB-7001", "message_id": "m-4", "correlation_id": "c-3"},
        ] + [{"called_at": _ts(7, i % 60), "method": "POST", "route": "/integration/v1/submissions/SUB-7002/status", "caller": "loader-platform", "request_summary": "status=PROCESSED", "http_status": 202,
              "response_summary": "accepted", "latency_ms": 30 + i, "decision": "ALLOW", "submission_id": "SUB-7002", "message_id": f"m-{10+i}", "correlation_id": f"c-{10+i}"} for i in range(20)],
        # RAW_ACCOUNTS has lost SERVICE_TIER and grown an extra column against contract v5
        "ALL_TAB_COLUMNS": [{"column_name": c} for c in ["ACCOUNT_NUMBER", "ACCOUNT_DISPLAY_NAME", "ACCOUNT_ID", "ACCOUNT_BASE_CURRENCY", "DEFAULT_DISPOSITION_METHOD", "AMEND_SEQ", "LEGACY_FLAG"]],
        "BBH_BUSINESS_DATE_CONTROL": [{"business_date": BD, "status": "WAITING", "expected_feeds": 3, "loaded_feeds": 2, "missing_feeds": "CASH", "blocked_feeds": None}],
        # the listener: transactions partition 1 has lag and has not seen an envelope for two hours
        "EVENT_OFFSET": [
            {"topic": "sdc.transactions", "partition_no": 0, "consumer_group": "hub-listener", "committed_offset": 1204881, "head_offset": 1204881, "last_event_ts": _ts(10, 58), "updated_at": _ts(10, 58)},
            {"topic": "sdc.transactions", "partition_no": 1, "consumer_group": "hub-listener", "committed_offset": 988120, "head_offset": 988131, "last_event_ts": _ts(8, 55), "updated_at": _ts(8, 55)},
            {"topic": "sdc.accounts", "partition_no": 0, "consumer_group": "hub-listener", "committed_offset": 203116, "head_offset": 203116, "last_event_ts": _ts(10, 40), "updated_at": _ts(10, 40)},
        ],
        # only the pricing event has arrived; the end-of-day (EDB) event has not
        "SYSTEM_EVENT": [{"event_id": "5", "event_name": "PRICING", "batch_dt": BD, "online_dt": BD, "received_at": _ts(22, 10, day=16)}],
    }


def airflow_transport(dags: dict) -> httpx.MockTransport:
    """dags: {dag_id: {"runs": [...], "tasks": {run_id: [...]}, "logs": {(run_id, task_id): text}}}"""
    def handler(req: httpx.Request) -> httpx.Response:
        p = req.url.path
        if p.endswith("/dags"):
            return httpx.Response(200, json={"dags": [{"dag_id": d} for d in dags], "total_entries": len(dags)})
        parts = p.split("/")
        if p.endswith("/dagRuns"):
            return httpx.Response(200, json={"dag_runs": dags.get(parts[-2], {}).get("runs", [])})
        if p.endswith("/tasks") and parts[-3] == "dags":
            return httpx.Response(200, json={"tasks": dags.get(parts[-2], {}).get("structure", [])})
        if parts[-2] == "dags" and parts[-1] in dags:
            return httpx.Response(200, json={"dag_id": parts[-1], "timetable_summary": "0 4 * * 1-5", "doc_md": dags[parts[-1]].get("doc", "")})
        if p.endswith("/taskInstances"):
            dag, rid = parts[-4], parts[-2]
            return httpx.Response(200, json={"task_instances": dags.get(dag, {}).get("tasks", {}).get(rid, [])})
        if "/logs/" in p:
            i = parts.index("taskInstances")
            dag, rid, tid = parts[i - 3], parts[i - 1], parts[i + 1]
            return httpx.Response(200, text=dags.get(dag, {}).get("logs", {}).get((rid, tid), "all good"))
        return httpx.Response(404, json={"detail": p})
    return httpx.MockTransport(handler)


@pytest.fixture()
def airflow_dags():
    rid = f"scheduled__{BD}T04:00:00+00:00"
    def run(dag, state, start, end):
        return {"dag_run_id": rid, "state": state, "start_date": start, "end_date": end, "logical_date": f"{BD}T04:00:00+00:00", "conf": {"business_date": BD}}
    def ti(task, state, start, end, try_number=1, map_index=-1, duration=None):
        return {"task_id": task, "state": state, "start_date": start, "end_date": end, "try_number": try_number, "map_index": map_index, "duration": duration}
    ok_tasks = [ti("discover_work_items", "success", f"{BD}T04:00:05+00:00", f"{BD}T04:00:09+00:00"),
                ti("process_file", "success", f"{BD}T04:00:10+00:00", f"{BD}T04:19:00+00:00", map_index=0),
                ti("process_file", "success", f"{BD}T04:00:10+00:00", f"{BD}T04:13:00+00:00", map_index=1),
                ti("completeness_and_sla", "success", f"{BD}T04:19:05+00:00", f"{BD}T04:19:07+00:00"),
                ti("dbt_build", "success", f"{BD}T04:19:10+00:00", f"{BD}T04:31:00+00:00")]
    def task(tid, cls, down, **kw):
        return {"task_id": tid, "class_ref": {"class_name": cls}, "downstream_task_ids": down, **kw}
    shape = [task("discover_work_items", "PythonOperator", ["process_file"]), task("process_file", "PythonOperator", ["completeness_and_sla"]),
             task("completeness_and_sla", "PythonOperator", ["dbt_build"]),
             task("dbt_build", "BashOperator", [], bash_command="dbt build --select tag:stg+ --vars '{business_date: {{ ds_nodash }}}'", doc_md="Builds staging and everything after it.")]
    return {
        "swp_positions_processing": {"runs": [run("swp_positions_processing", "success", f"{BD}T04:00:00+00:00", f"{BD}T04:31:00+00:00")], "tasks": {rid: ok_tasks}, "logs": {}, "structure": shape,
                                     "doc": "Positions: files in, RAW, staging, IMDS."},
        "swp_cash_processing": {"runs": [run("swp_cash_processing", "failed", f"{BD}T04:30:00+00:00", f"{BD}T04:31:40+00:00")], "structure": shape,
                                "tasks": {rid: [ti("discover_work_items", "success", f"{BD}T04:30:01+00:00", f"{BD}T04:30:04+00:00"),
                                                ti("process_file", "failed", f"{BD}T04:30:05+00:00", f"{BD}T04:31:40+00:00", try_number=2, map_index=0),
                                                ti("dbt_build", "upstream_failed", None, None)]},
                                "logs": {(rid, "process_file"): "INFO - PROCESSING FILE\nEVENT files_quarantined id=103 error_code=TRAILER_COUNT_MISMATCH\nERROR - Task failed with exception\n"}},
        "swp_account_processing": {"runs": [run("swp_account_processing", "running", f"{BD}T03:00:00+00:00", None)],
                                   "tasks": {rid: [ti("discover_work_items", "success", f"{BD}T03:00:01+00:00", f"{BD}T03:00:03+00:00"), ti("process_file", "running", f"{BD}T03:01:00+00:00", None, map_index=0)]}, "logs": {}},
        "swp_transactions_events": {"runs": [run("swp_transactions_events", "success", f"{BD}T09:00:00+00:00", f"{BD}T09:06:00+00:00")], "tasks": {rid: [ti("load_box", "success", f"{BD}T09:00:01+00:00", f"{BD}T09:05:50+00:00")]}, "logs": {}},
        "swp_fee_loader_outbound": {"runs": [run("swp_fee_loader_outbound", "success", f"{BD}T06:00:00+00:00", f"{BD}T06:06:00+00:00")], "tasks": {rid: [ti("generate_and_submit", "success", f"{BD}T06:00:01+00:00", f"{BD}T06:05:50+00:00")]}, "logs": {}},
    }


@pytest.fixture()
def dbt_dir(tmp_path):
    """<dir>/<dag_id>/target/{run_results,manifest}.json for the positions pipeline, with one warning test."""
    d = tmp_path / "dbt" / "swp_positions_processing" / "target"
    d.mkdir(parents=True)
    inv = "inv-pos-20261216"
    rr = {"metadata": {"invocation_id": inv, "generated_at": f"{BD}T04:31:00Z"}, "args": {"vars": {"business_date": "20261216"}}, "results": [
        {"unique_id": "model.sei_hub.stg_eod_positions", "status": "success", "execution_time": 12.1, "timing": [{"name": "execute", "started_at": f"{BD}T04:19:10Z", "completed_at": f"{BD}T04:19:22Z"}], "adapter_response": {"rows_affected": 48210}},
        {"unique_id": "test.sei_hub.not_null_stg_eod_positions_instrument_id", "status": "pass", "failures": 0, "execution_time": 1.0, "timing": [{"name": "execute", "started_at": f"{BD}T04:19:30Z", "completed_at": f"{BD}T04:19:31Z"}]},
        {"unique_id": "test.sei_hub.accepted_values_stg_eod_positions_currency_cd", "status": "warn", "failures": 7, "execution_time": 1.2, "message": "Got 7 results, configured to warn", "timing": [{"name": "execute", "started_at": f"{BD}T04:19:32Z", "completed_at": f"{BD}T04:19:33Z"}]},
    ]}
    man = {"nodes": {
        "model.sei_hub.stg_eod_positions": {"resource_type": "model", "name": "stg_eod_positions", "schema": "STG", "depends_on": {"nodes": ["source.sei_hub.raw.raw_eod_positions"]}, "config": {"materialized": "view"}},
        "test.sei_hub.not_null_stg_eod_positions_instrument_id": {"resource_type": "test", "name": "not_null_stg_eod_positions_instrument_id", "column_name": "INSTRUMENT_ID", "test_metadata": {"name": "not_null"}, "depends_on": {"nodes": ["model.sei_hub.stg_eod_positions"]}, "attached_node": "model.sei_hub.stg_eod_positions"},
        "test.sei_hub.accepted_values_stg_eod_positions_currency_cd": {"resource_type": "test", "name": "accepted_values_stg_eod_positions_currency_cd", "column_name": "CURRENCY_CD", "test_metadata": {"name": "accepted_values"}, "depends_on": {"nodes": ["model.sei_hub.stg_eod_positions"]}, "attached_node": "model.sei_hub.stg_eod_positions"}},
        "sources": {"source.sei_hub.raw.raw_eod_positions": {"resource_type": "source", "name": "raw_eod_positions", "identifier": "RAW_EOD_POSITIONS", "schema": "RAW"}}}
    (d / "run_results.json").write_text(json.dumps(rr))
    (d / "manifest.json").write_text(json.dumps(man))
    return tmp_path / "dbt"


@pytest.fixture()
def sources(env, tables, airflow_dags, dbt_dir):
    from integration360.adapters import AirflowReader, DbtResultsReader, FakeSource, Sources
    fake = FakeSource(tables)
    af = AirflowReader("http://airflow.test/api/v1", "u", "p", transport=airflow_transport(airflow_dags))
    dbt = DbtResultsReader(str(dbt_dir))
    return Sources(fake, env, airflow=af, dbt=dbt)


@pytest.fixture()
def observed(sources, env):
    """Pull Airflow and dbt, then observe the business date: the state every API test starts from."""
    from integration360.engine.observe import observe, pull
    pulled = pull(sources, datetime(2026, 12, 1))
    res = observe(sources, [BD], env, now=NOW)
    return {"pulled": pulled, **res}


@pytest.fixture()
def client(sources, env):
    from fastapi.testclient import TestClient
    from integration360.app import create_app
    app = create_app(sources=sources, s=env, start_scheduler=False)
    with TestClient(app) as c:
        yield c
