"""The API the CP 360 console and the standalone page read."""
import json

from conftest import BD


def test_health_and_sources(client):
    h = client.get("/integration360/health").json()
    assert h["ok"] and h["pipelines"] == 16 and h["sources"]["oracle_control"]["available"] and h["sources"]["airflow"]["available"]
    assert "password" not in json.dumps(h).lower()


def test_estate_board(client, observed):
    e = client.get("/integration360/estate", params={"date": BD}).json()
    assert e["date_open"] and "Cash balances" in e["outstanding"]
    assert e["cells"]["file"]["completeness"]["status"] == "red" and e["cells"]["file"]["pipelines"] == 11
    row = next(p for p in e["pipelines"] if p["pipeline_id"] == "file-cash")
    assert row["status"] == "red" and row["error_code"] == "TRAILER_COUNT_MISMATCH"
    assert client.get("/integration360/estate", params={"date": "16-12-2026"}).status_code == 400


def test_console_contract_pipelines_history_runs_findings_search(client, observed):
    d = client.get("/integration360/pipelines", params={"days": 14}).json()["dags"]
    assert "swp_positions_processing" in d and d["swp_cash_processing"]["run"]["state"] == "failed" and d["swp_cash_processing"]["status"] == "red"
    h = client.get("/integration360/history", params={"days": 31}).json()["dags"]
    assert any(r["business_date"] == BD for r in h["swp_positions_processing"])
    r = client.get("/integration360/runs/swp_cash_processing").json()
    t = next(t for run in r["runs"] for t in run["tasks"] if t["state"] == "failed")
    assert t["error_code"] == "TRAILER_COUNT_MISMATCH" and t["error_class"] == "reject"
    assert r["verdicts"][0]["status"] == "red"
    f = client.get("/integration360/findings/swp_positions_processing", params={"business_date": BD}).json()["findings"]
    assert len(f) == 3
    s = client.get("/integration360/search", params={"q": "TRAILER_COUNT"}).json()
    assert s["tasks"]


def test_channel_pages(client, observed):
    fl = client.get("/integration360/files", params={"date": BD}).json()
    assert fl["counts"]["absent"] == 5 and fl["counts"]["quarantined"] == 2
    # FUNDCUTOFF now has a contract and a pipeline (reference data), so it is expected; it still shows the zero-row rejection
    assert any(f["interface"] == "FUNDCUTOFF" and f["expected"] and f["error_code"] == "ZERO_ROWS_NOT_ALLOWED" for f in fl["files"])
    absent = [f["interface"] for f in fl["files"] if f["status"] == "ABSENT"]
    assert "TAXLOTS" in absent and fl["landing"][1]["trailer_count"] == 2
    ev = client.get("/integration360/events", params={"date": BD}).json()
    t = next(x for x in ev["topics"] if x["topic"] == "sdc.transactions")
    assert t["open"] == 1 and t["gaps"] == 2 and t["partitions"] == 2
    ob = client.get("/integration360/outbound", params={"date": BD}).json()
    fee = next(x for x in ob["loaders"] if x["loader"] == "FEE_LOADER")
    assert fee["open"] == 1 and fee["oldest_open_min"] > 60
    ac = client.get("/integration360/api-calls", params={"date": BD, "outcome": "rejected"}).json()
    assert ac["stats"]["calls"] == 23 and len(ac["calls"]) == 1 and ac["calls"][0]["http"] == 422
    rc = client.get("/integration360/recon", params={"date": BD, "dag_id": "swp_positions_processing"}).json()
    assert rc["rows"] and not rc["gaps"]


def test_exceptions_in_three_classes(client, observed):
    x = client.get("/integration360/exceptions", params={"date": BD}).json()
    c = x["counts"]
    assert c["reject"] >= 1 and c["hold"] >= 2
    kinds = {(e["kind"], e["cls"]) for e in x["exceptions"]}
    assert ("file", "reject") in kinds and ("held_rows", "hold") in kinds and ("submission", "hold") in kinds and ("api_call", "reject") in kinds
    assert "hunter2" not in json.dumps(x)
    tx = client.get("/integration360/taxonomy").json()
    assert set(tx["classes"]) == {"reject", "hold", "exception", "technical"}
    assert client.get("/integration360/taxonomy/TRAILER_COUNT_MISMATCH").json()["cls"] == "reject"


def test_badrows_allowlist_and_columns(client, observed):
    r = client.get("/integration360/badrows", params={"stg": "stg_account", "raw": "raw_accounts", "business_date": BD, "cols": "ACCOUNT_BASE_CURRENCY"})
    assert r.status_code == 200 and r.json()["bad_rows"] == 12
    assert client.get("/integration360/badrows", params={"stg": "stg_account;--", "raw": "raw_accounts", "business_date": BD}).status_code == 400
    r = client.get("/integration360/badrows", params={"stg": "stg_account", "raw": "raw_accounts", "business_date": BD, "cols": "ACCOUNT_NUMBER"})
    assert r.status_code == 400 and "identifying" in r.json()["detail"]


def test_notes_views_alerts_observe(client, observed):
    r = client.post("/integration360/note", json={"dag_id": "swp_cash_processing", "business_date": BD, "root_cause": "provider trailer off by 6", "action": "resend requested", "author": "ops"})
    assert r.status_code == 200
    assert client.get("/integration360/notes/swp_cash_processing").json()["notes"][0]["root_cause"].startswith("provider")
    assert client.post("/integration360/views", json={"name": "red files", "query": "channel=file status=red", "owner": "ops"}).status_code == 200
    assert client.get("/integration360/views").json()["views"][0]["name"] == "red files"
    al = client.get("/integration360/alerts").json()["alerts"]
    assert any(a["kind"] == "missing_file" for a in al)
    o = client.post("/integration360/observe", params={"date": BD}).json()
    assert o["verdicts"] == 16 and o["alerts_raised"] == 0
    assert "ACCOUNTS" in [d["interface"] for d in client.get("/integration360/schema/drift").json()["drifts"]]
    assert client.get("/integration360/rollups", params={"date": BD}).json()["rollups"]


def test_root_page_renders(client, observed):
    r = client.get("/", params={"date": BD})
    assert r.status_code == 200 and "Cash balances" in r.text and "TRAILER_COUNT_MISMATCH" in r.text and "hunter2" not in r.text


def test_board_bootstraps_the_estate_and_serves_its_script(client, observed):
    r = client.get("/", params={"date": BD})
    assert r.status_code == 200 and 'id=boot type="application/json"' in r.text and '/static/console.js' in r.text
    import json
    boot = json.loads(r.text.split('<script id=boot type="application/json">')[1].split("</script>")[0].replace("<\\/", "</"))
    assert boot["business_date"] == BD and any(p["name"] == "Cash balances" for p in boot["pipelines"])
    acct = [p for p in boot["pipelines"] if p["pipeline_id"] == "file-acct"][0]
    assert "ACCOUNTS" in acct["interfaces"] and "stg_account" in acct["staging"] and "int_account" in acct["intermediate"]
    js = client.get("/static/console.js"); css = client.get("/static/console.css")
    assert js.status_code == 200 and "renderDash" in js.text and css.status_code == 200 and "--navy" in css.text


def test_oracle_reason_names_the_code_not_the_message():
    from integration360.adapters.oracle import OracleSource
    class Boom(Exception):
        pass
    src = OracleSource("db-host:1521/svc", "u", "p")
    import integration360.adapters.oracle as mod
    class FakeDriver:
        @staticmethod
        def connect(**kw):
            raise Boom("ORA-12154: TNS:could not resolve the connect identifier specified at db-host.example.com")
    import sys
    sys.modules["oracledb"], saved = FakeDriver, sys.modules.get("oracledb")
    try:
        assert src.query("SELECT 1 FROM dual") == [] and src.reason == "Boom ORA-12154"
    finally:
        if saved is not None:
            sys.modules["oracledb"] = saved
        else:
            del sys.modules["oracledb"]
