"""The event listener: the task pods' structured events arrive through the collector, land once, and become evidence."""
import json

from conftest import BD

TOK = "collector-token"


def _hec(client, items, token=TOK):
    body = "\n".join(json.dumps(i) for i in items)
    return client.post("/services/collector/event", content=body, headers={"Authorization": f"Splunk {token}", "content-type": "application/json"})


def test_hec_endpoint_dedupes_and_derives(client, env, monkeypatch):
    from integration360.config import reset_settings
    monkeypatch.setenv("I360_INGEST_TOKEN", TOK)
    reset_settings()
    base = {"correlation_id": "corr-77", "business_date": "20261216", "target_system": "oracle-raw", "dag_id": "swp_taxlots_processing", "run_id": "manual__77"}
    items = [
        {"time": 1765944000, "sourcetype": "airflow:task", "event": {**base, "task_id": "process_file", "try_number": 1, "map_index": 0, "event": "task_start", "status": "running"}},
        {"time": 1765944120, "sourcetype": "loader", "event": "EVENT files_quarantined id=131 error_code=TRAILER_COUNT_MISMATCH"},
        {"time": 1765944121, "sourcetype": "airflow:task", "event": {**base, "task_id": "process_file", "try_number": 1, "map_index": 0, "event": "task_failed", "status": "failed", "duration_ms": 121000,
                                                                   "message": "EVENT files_quarantined id=131 error_code=TRAILER_COUNT_MISMATCH password=hunter2"}},
        {"time": 1765944200, "sourcetype": "dbt:json", "event": {**base, "event": "dbt_node_finish", "unique_id": "test.hub.not_null_stg_taxlot_taxlot_id", "status": "fail", "failures": 4, "column_name": "TAXLOT_ID", "test_name": "not_null"}},
    ]
    assert _hec(client, items, token="wrong").status_code == 401
    r = _hec(client, items)
    assert r.status_code == 200 and r.json()["code"] == 0
    assert r.json()["new"] == 4 and r.json()["tasks"] == 2 and r.json()["tests"] == 1
    # redelivered by the collector: nothing lands twice
    again = _hec(client, items).json()
    assert again["new"] == 0 and again["duplicates"] == 4 and again["tasks"] == 0
    runs = client.get("/integration360/runs/swp_taxlots_processing").json()["runs"]
    run = next(r for r in runs if r["run_id"] == "manual__77")
    failed = next(t for t in run["tasks"] if t["state"] == "failed")
    assert failed["error_code"] == "TRAILER_COUNT_MISMATCH" and failed["duration_s"] == 121.0 and "hunter2" not in json.dumps(failed)
    f = client.get("/integration360/findings/swp_taxlots_processing").json()["findings"]
    assert f[0]["status"] == "fail" and f[0]["failures"] == 4 and f[0]["column_name"] == "TAXLOT_ID"
    st = client.get("/integration360/events/stream", params={"dag_id": "swp_taxlots_processing"}).json()
    assert len(st["events"]) == 3 and st["events"][0]["correlation_id"] == "corr-77"
    by_corr = client.get("/integration360/events/stream", params={"correlation_id": "corr-77"}).json()["events"]
    assert len(by_corr) == 3
    loader = client.get("/integration360/events/stream", params={"event": "files_quarantined"}).json()["events"]
    assert loader[0]["error_code"] == "TRAILER_COUNT_MISMATCH" and loader[0]["status"] == "failed"
    reset_settings()


def test_plain_ingest_and_replay(client):
    evs = [{"dag_id": "swp_cash_processing", "run_id": "r-9", "task_id": "dbt_build", "try_number": 1, "event": "task_success", "status": "success",
            "ts": f"{BD}T05:00:00Z", "duration_ms": 9000, "business_date": BD, "event_id": "ev-fixed-1"}]
    r = client.post("/integration360/ingest/events", json=evs)
    assert r.status_code == 202 and r.json()["new"] == 1 and r.json()["tasks"] == 1
    rp = client.post("/integration360/events/replay", params={"dag_id": "swp_cash_processing", "date": BD}).json()
    assert rp["events"] == 1 and rp["tasks"] == 1
    assert client.post("/integration360/ingest/events", content=b"not json at all").json()["new"] == 0


def test_listener_page(client, observed):
    l = client.get("/integration360/listener", params={"date": BD}).json()
    t = {x["topic"]: x for x in l["topics"]}
    assert t["sdc.transactions"]["stalled"] == 1 and t["sdc.transactions"]["lag"] == 11 and t["sdc.accounts"]["lag"] == 0
    assert [e["name"] for e in l["system_events"]] == ["PRICING"]
    assert l["gate"]["satisfied"] is False and l["gate"]["arms"][0]["name"] == "event arm"
    ev = client.get("/integration360/events", params={"date": BD}).json()
    assert ev["gate"]["date_control"] == "PENDING" and len(ev["listener"]) == 3
