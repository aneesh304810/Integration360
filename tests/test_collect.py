"""The collection ledger: a collection pulls and observes and leaves a row; a failure leaves a row that says where; the console
reads the connectors directly for the dates the store does not have."""
from datetime import datetime, timezone

from conftest import BD


def test_collect_writes_a_ledger_row_and_the_state_says_no_fallback(client, sources):
    r = client.post("/integration360/collect", json={"dates": [BD], "mode": "initial", "requested_by": "airflow"}).json()
    assert r["status"] == "succeeded" and r["mode"] == "initial" and r["requested_by"] == "airflow" and r["dates"] == [BD]
    assert r["pulled_json"]["airflow_events"] > 0 and r["verdicts"] > 0 and r["failed_step"] is None
    st = client.get("/integration360/collection").json()
    assert st["live_fallback"] is False and st["latest"]["collection_id"] == r["collection_id"] and st["collected_dates"] == [BD]
    assert st["latest"]["sources"]["airflow"]["available"] is True
    # the console's history now has the date
    h = client.get("/integration360/history", params={"days": 31}).json()["dags"]
    assert any(any(x["business_date"] == BD for x in rows) for rows in h.values())


def test_collect_rejects_a_bad_token_and_a_bad_date(client, monkeypatch):
    from integration360.config import reset_settings
    monkeypatch.setenv("I360_INGEST_TOKEN", "t0k")
    reset_settings()
    client.app.state.settings = __import__("integration360.config", fromlist=["settings"]).settings()
    assert client.post("/integration360/collect", json={"dates": [BD]}).status_code == 401
    assert client.post("/integration360/collect", json={"dates": [BD]}, headers={"Authorization": "Bearer t0k"}).status_code == 200
    assert client.post("/integration360/collect", json={"dates": ["16-12-2026"]}, headers={"Authorization": "Bearer t0k"}).status_code == 400
    monkeypatch.delenv("I360_INGEST_TOKEN"); reset_settings()


def test_a_failed_collection_turns_the_fallback_on_and_says_why(client, sources, monkeypatch):
    import integration360.engine.collect as col
    def boom(*a, **k):
        raise RuntimeError("ORA-12541 on db-host.example.corp")
    monkeypatch.setattr(col, "pull", boom)
    r = client.post("/integration360/collect", json={"dates": [BD], "mode": "scheduled", "requested_by": "airflow"}).json()
    assert r["status"] == "failed" and r["failed_step"] == "pull" and "RuntimeError" in r["error"] and "example.corp" not in r["error"]
    st = client.get("/integration360/collection").json()
    assert st["live_fallback"] is True and "failed at pull" in st["reason"] and st["collected_dates"] == []


def test_state_before_any_collection_and_after_a_stale_one(client, monkeypatch):
    st = client.get("/integration360/collection").json()
    assert st["live_fallback"] is True and st["reason"] == "nothing has been collected yet" and st["latest"] is None
    from integration360.engine import collect as col
    from integration360.store import repo
    old = datetime(2026, 12, 10, 4, 0)
    repo.save_collection({"collection_id": "col_old", "mode": "scheduled", "requested_by": "airflow", "dates_json": ["2026-12-10"], "started_at": old, "ended_at": old, "status": "succeeded"})
    s = client.app.state.settings
    st2 = col.state(s, now=datetime(2026, 12, 17, 9, 0, tzinfo=timezone.utc))
    assert st2["live_fallback"] is True and "minutes ago" in st2["reason"]


def test_live_reads_the_connectors_without_the_store(client, sources):
    # nothing collected: the live read still answers from the mocked Airflow and the fake control tables
    r = client.get(f"/integration360/live/swp_cash_processing?date={BD}").json()
    assert r["mode"] == "live" and r["sources"]["airflow"] == "read" and r["sources"]["control"] == "read"
    assert r["run"]["state"] == "failed" and any(t["task_id"] == "process_file" and t["state"] == "failed" for t in r["tasks"])
    assert r["status"] == "red" and "run failed" in r["reason"]
    assert all(set(x) <= {"FILE_NAME", "STATUS", "FILE_ROW_COUNT", "TRAILER_ROW_COUNT", "RAW_ROW_COUNT", "RETRY_COUNT", "ERROR_CODE"} for x in r["registry"])
    ok = client.get(f"/integration360/live/swp_positions_processing?date={BD}").json()
    assert ok["run"]["state"] == "success" and ok["status"] in ("green", "amber")
    assert client.get(f"/integration360/live/no_such?date={BD}").status_code == 404


def test_scheduler_cycle_goes_through_the_ledger(sources, env):
    from integration360.engine.scheduler import Scheduler
    from integration360.store import repo
    sch = Scheduler(sources, every_s=0)
    c = sch.cycle()
    assert c["status"] in ("succeeded", "partial") and c["collection_id"].startswith("col_")
    assert repo.collections(1)[0]["mode"] == "cycle"
