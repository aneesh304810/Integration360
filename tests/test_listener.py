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


def test_dbt_native_json_log_and_forwarder_fields(client):
    """dbt --log-format json as the forwarder sends it: the pod labels ride in `fields`, NodeFinished becomes a test or model row, the run keeps its business date."""
    inv = "7c1e-invocation"
    fields = {"kubernetes.labels.dag_id": "swp_account_processing", "kubernetes.labels.run_id": "scheduled__2026-12-16", "kubernetes.labels.task_id": "dbt_build"}
    items = [
        {"time": 1765944000, "sourcetype": "dbt:json", "fields": fields,
         "event": {"info": {"name": "MainReportArgs", "invocation_id": inv, "ts": "2026-12-17T04:19:10Z", "msg": "args"}, "data": {"args": {"vars": {"business_date": "20261216"}}}}},
        {"time": 1765944012, "sourcetype": "dbt:json", "fields": fields,
         "event": json.dumps({"info": {"name": "NodeFinished", "invocation_id": inv, "ts": "2026-12-17T04:19:22Z", "msg": "done"},
                              "data": {"node_info": {"unique_id": "model.hub.stg_account", "resource_type": "model", "node_status": "success"},
                                       "run_result": {"status": "success", "execution_time": 12.1, "adapter_response": {"rows_affected": 12000}, "message": "CREATE VIEW"}}})},
        {"time": 1765944013, "sourcetype": "dbt:json", "fields": fields,
         "event": {"info": {"name": "NodeFinished", "invocation_id": inv, "ts": "2026-12-17T04:19:23Z", "msg": "done"},
                   "data": {"node_info": {"unique_id": "test.hub.not_null_stg_account_account_base_currency", "resource_type": "test", "node_status": "fail"},
                            "run_result": {"status": "fail", "failures": 12, "message": "Got 12 results, configured to fail if != 0 (host db01.example.internal)"}}}},
        {"time": 1765944030, "sourcetype": "dbt:json", "fields": fields,
         "event": {"info": {"name": "EndOfRunSummary", "invocation_id": inv, "ts": "2026-12-17T04:19:40Z", "msg": "Done. PASS=9 WARN=0 ERROR=1"}, "data": {"num_errors": 1}}},
    ]
    r = client.post("/integration360/ingest/events", json=items)
    assert r.status_code == 202 and r.json()["new"] == 4 and r.json()["tests"] == 2
    runs = client.get("/integration360/runs/swp_account_processing").json()["runs"]
    run = next(x for x in runs if x["run_id"] == inv)
    assert run["business_date"] == "2026-12-16" and run["state"] == "failed"      # the args event set the date, the end event the state, the node events kept both
    f = client.get("/integration360/findings/swp_account_processing", params={"business_date": "2026-12-16"}).json()["findings"]
    fail = next(x for x in f if x["status"] == "fail")
    assert fail["failures"] == 12 and "db01" not in json.dumps(fail)
    assert client.post("/integration360/ingest/events", json=items).json()["duplicates"] == 4


def test_vector_record_labels_and_annotations():
    """A Vector record: the real run id is in the annotations, the sanitised one in the labels; the event's own field wins over both."""
    from integration360.ingest.events import unwrap
    rec = {"message": json.dumps({"event": "task_failed", "status": "failed", "try_number": 2}), "kubernetes": {
        "labels": {"dag_id": "swp_cash_processing", "task_id": "process_file", "run_id": "scheduled__2026-12-16T040000-0000-abc12", "try_number": "2", "map_index": "0"},
        "annotations": {"dag_id": "swp_cash_processing", "task_id": "process_file", "run_id": "scheduled__2026-12-16T04:00:00+00:00", "try_number": "2"}}}
    d = unwrap({"event": rec["message"], "fields": {}, "kubernetes": rec["kubernetes"]})
    assert d["run_id"] == "scheduled__2026-12-16T04:00:00+00:00" and d["map_index"] == "0" and d["try_number"] == 2 and d["dag_id"] == "swp_cash_processing"


def test_splunk_reader_pulls_the_same_stream(env, monkeypatch):
    from datetime import datetime

    import httpx

    from integration360.adapters import SplunkReader
    from integration360.ingest import ingest_events
    from integration360.store import repo
    seen = {}
    def handler(req: httpx.Request) -> httpx.Response:
        seen["path"] = req.url.path
        from urllib.parse import unquote_plus
        seen["body"] = unquote_plus(req.content.decode())
        if req.url.path.endswith("/server/info"):
            return httpx.Response(200, json={"entry": [{"content": {"version": "9.2"}}]})
        line = json.dumps({"info": {"name": "NodeFinished", "invocation_id": "inv-s1", "ts": "2026-12-17T05:00:00Z"},
                           "data": {"node_info": {"unique_id": "test.hub.unique_stg_taxlot_taxlot_id", "resource_type": "test"}, "run_result": {"status": "warn", "failures": 2}}})
        return httpx.Response(200, json={"results": [
            {"_time": "2026-12-17T05:00:10Z", "_raw": "EVENT raw_rows_loaded id=140 rows=337379", "dag_id": "swp_taxlots_processing", "run_id": "r-s1", "task_id": "process_file"},
            {"_time": "2026-12-17T05:00:00Z", "_raw": line, "dag_id": "swp_taxlots_processing", "run_id": "r-s1", "task_id": "dbt_build", "business_date": "2026-12-16"}]})
    rdr = SplunkReader("https://splunk.test:8089", "tok", "hub_app", "dbt:json,loader", "namespace=workers", transport=httpx.MockTransport(handler))
    assert rdr.available and rdr.ping()["ok"]
    items = rdr.pull(datetime(2026, 12, 17, 4, 0))
    assert "index=hub_app" in seen["body"] and "sourcetype=dbt:json" in seen["body"] and "namespace=workers" in seen["body"] and seen["path"] == "/services/search/jobs"
    assert len(items) == 2 and items[0]["event"].startswith("{")           # oldest first
    res = ingest_events(items, source="splunk")
    assert res["new"] == 2 and res["tests"] == 1
    assert repo.events(dag_id="swp_taxlots_processing", event="raw_rows_loaded")[0]["status"] == "success"
    t = repo.tests_for("swp_taxlots_processing", "2026-12-16")
    assert t and t[0]["status"] == "warn" and t[0]["failures"] == 2
    # the admin connector and the pull cycle
    from integration360 import admin
    from integration360.adapters import FakeSource, Sources
    from integration360.config import reset_settings, settings
    monkeypatch.setenv("SPLUNK_URL", "https://splunk.test:8089"); monkeypatch.setenv("SPLUNK_INDEX", "hub_app"); monkeypatch.setenv("SPLUNK_TOKEN", "tok")
    reset_settings()
    chk = admin.check("splunk", transport=httpx.MockTransport(handler))
    assert chk["ok"] and "9.2" in chk["detail"] and "splunk.test" not in json.dumps(chk)
    src = Sources(FakeSource({}), settings(), splunk=rdr)
    assert src.status()["splunk"]["available"]
    from integration360.engine.observe import pull
    assert pull(src, datetime(2026, 12, 17, 4, 0))["splunk_events"] == 0     # the same two lines again: nothing new
    for k in ("SPLUNK_URL", "SPLUNK_INDEX", "SPLUNK_TOKEN"):
        monkeypatch.delenv(k)
    reset_settings()
