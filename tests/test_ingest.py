"""Push mode: the callbacks and post-run scripts post here; the body is verified then parsed with redaction."""
import json

from conftest import BD


def test_verify_signature_and_token(env, monkeypatch):
    from integration360.config import reset_settings
    from integration360.ingest import sign, verify
    body = b'{"dag_id":"x","run_id":"y"}'
    assert verify(body, {}) == "unsigned"
    monkeypatch.setenv("I360_WEBHOOK_SECRET", "s3")
    reset_settings()
    assert verify(body, {}) == "missing signature"
    assert verify(body, {"X-I360-Signature": sign(body, "s3")}) == "ok"
    assert verify(body, {"X-I360-Signature": sign(body, "other")}) == "bad signature"
    monkeypatch.setenv("I360_INGEST_TOKEN", "tok")
    reset_settings()
    assert verify(body, {"Authorization": "Bearer tok"}) == "ok"
    assert verify(body, {"Authorization": "Bearer nope"}) == "bad signature" or verify(body, {"Authorization": "Bearer nope"}) == "missing signature"


def test_ingest_endpoints_require_signature_when_configured(client, env, monkeypatch):
    from integration360.config import reset_settings
    from integration360.ingest import sign
    monkeypatch.setenv("I360_WEBHOOK_SECRET", "s3")
    reset_settings()
    ev = {"kind": "task", "dag_id": "swp_cash_processing", "run_id": "manual__1", "task_id": "process_file", "state": "failed", "try_number": 1,
          "start_date": f"{BD}T04:30:05+00:00", "end_date": f"{BD}T04:31:40+00:00", "business_date": BD, "run_state": "failed",
          "error": "EVENT files_quarantined id=103 error_code=TRAILER_COUNT_MISMATCH password=hunter2"}
    body = json.dumps(ev).encode()
    assert client.post("/integration360/ingest/airflow", content=body).status_code == 401
    r = client.post("/integration360/ingest/airflow", content=body, headers={"X-I360-Signature": sign(body, "s3"), "content-type": "application/json"})
    assert r.status_code == 202 and r.json()["tasks"] == 1
    runs = client.get("/integration360/runs/swp_cash_processing").json()["runs"]
    t = next(t for r_ in runs for t in r_["tasks"] if r_["run_id"] == "manual__1")
    assert t["error_code"] == "TRAILER_COUNT_MISMATCH" and "hunter2" not in json.dumps(t)
    reset_settings()


def test_ingest_dbt_and_check(client, dbt_dir):
    rr = json.loads((dbt_dir / "swp_positions_processing" / "target" / "run_results.json").read_text())
    man = json.loads((dbt_dir / "swp_positions_processing" / "target" / "manifest.json").read_text())
    r = client.post("/integration360/ingest/dbt", json={"dag_id": "swp_positions_processing", "run_results": rr, "manifest": man})
    assert r.status_code == 202 and r.json()["tests"] == 3
    f = client.get("/integration360/findings/swp_positions_processing", params={"business_date": BD}).json()["findings"]
    warn = next(x for x in f if x["status"] == "warn")
    assert warn["failures"] == 7 and warn["column_name"] == "CURRENCY_CD"
    r = client.post("/integration360/ingest/check", json={"dag_id": "swp_cash_processing", "run_id": "chk-1", "business_date": BD,
                                                           "checks": [{"name": "cash_balances_tie", "status": "fail", "failures": 3, "message": "3 accounts off by FX"}]})
    assert r.status_code == 202 and r.json()["tests"] == 1
    assert client.post("/integration360/ingest/airflow", json={"kind": "run"}).status_code == 422
