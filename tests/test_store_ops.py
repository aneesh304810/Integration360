"""The store as the archive: retention, the file archive and replay, HEC acknowledgement, the DDL for the DBA."""
import json
from datetime import datetime, timedelta

from conftest import BD


def test_retention_purge_keeps_what_the_rules_say(env):
    from integration360.store import db, repo
    from integration360.store.retention import policy, purge
    now = datetime(2026, 12, 17, 12, 0)
    old, recent = now - timedelta(days=120), now - timedelta(days=5)
    repo.save_run({"run_key": "d:old", "dag_id": "d", "run_id": "old", "business_date": "2026-08-01", "state": "success", "source": "airflow", "received_at": now - timedelta(days=500)})
    repo.save_tasks([{"task_key": "d:old:t:1", "run_key": "d:old", "dag_id": "d", "task_id": "t", "state": "success", "try_number": 1, "received_at": now - timedelta(days=500)}])
    repo.save_run({"run_key": "d:new", "dag_id": "d", "run_id": "new", "business_date": BD, "state": "success", "source": "airflow", "received_at": recent})
    repo.save_events([{"event_id": "e-old", "event": "task_end", "received_at": old}, {"event_id": "e-new", "event": "task_end", "received_at": recent}])
    repo.add_note("d", "old note", "kept", "ops")
    p = policy(env)
    assert p["events_days"] == 90 and p["runs_days"] == 400 and p["notes_days"] == 0
    res = purge(env, now)
    assert res["i360_event"] == 1 and res["i360_run"] == 1 and res["i360_task"] == 1 and "i360_note" not in res
    assert [e["event_id"] for e in repo.events(limit=10)] == ["e-new"] and [r["run_id"] for r in repo.runs_for("d")] == ["new"]
    assert len(repo.notes("d")) == 1


def test_archive_reader_and_replay(env, tmp_path, monkeypatch):
    from integration360.adapters import ArchiveReader
    from integration360.ingest import ingest_events
    from integration360.store import repo
    d = tmp_path / "archive"
    d.mkdir()
    lines = [json.dumps({"message": json.dumps({"event": "task_success", "status": "success", "duration_ms": 4000}),
                         "kubernetes": {"annotations": {"dag_id": "swp_taxlots_processing", "run_id": "scheduled__x", "task_id": "process_file", "try_number": "1"}},
                         "@timestamp": "2026-12-17T04:10:00Z"}),
             json.dumps({"message": "EVENT files_loaded id=140", "kubernetes": {"annotations": {"dag_id": "swp_taxlots_processing", "run_id": "scheduled__x", "task_id": "process_file"}}}),
             ""]
    (d / "vector-2026-12-17.ndjson").write_text("\n".join(lines))
    import gzip
    with gzip.open(d / "vector-2026-12-16.ndjson.gz", "wt") as fh:
        fh.write(json.dumps({"message": "EVENT raw_rows_loaded id=139 rows=100", "kubernetes": {"annotations": {"dag_id": "swp_taxlots_processing", "run_id": "scheduled__w", "task_id": "process_file"}}}) + "\n")
    rdr = ArchiveReader(str(d))
    assert rdr.available and len(rdr.files()) == 2 and len(rdr.lines()) == 3
    res = ingest_events(rdr.lines(), source="archive")
    assert res["new"] == 3 and res["tasks"] == 1
    assert ingest_events(rdr.lines(), source="archive")["duplicates"] == 3            # replay lands nothing twice
    assert repo.runs_for("swp_taxlots_processing")[0]["tasks"][0]["duration_s"] == 4.0
    # the CLI replay and the pull both read it
    from integration360.cli import main
    assert main(["replay", "--from", str(d)]) == 0 and main(["replay", "--from", str(d / "nowhere")]) == 2
    from integration360.adapters import FakeSource, Sources
    from integration360.config import reset_settings, settings
    from integration360.engine.observe import pull
    monkeypatch.setenv("I360_EVENT_ARCHIVE", str(d))
    reset_settings()
    src = Sources(FakeSource({}), settings())
    assert src.status()["archive"]["available"] and pull(src, datetime(2026, 1, 1))["archive_events"] == 0
    from integration360 import admin
    assert admin.check("archive")["ok"] and "2 archive file" in admin.check("archive")["detail"]
    monkeypatch.delenv("I360_EVENT_ARCHIVE")
    reset_settings()


def test_hec_acknowledgement(client):
    ev = {"dag_id": "swp_cash_processing", "run_id": "r-ack", "task_id": "dbt_build", "event": "task_success", "status": "success", "event_id": "ev-ack-1"}
    r = client.post("/services/collector/event", json=ev, headers={"X-Splunk-Request-Channel": "chan-1"})
    assert r.status_code == 200 and r.json()["code"] == 0 and r.json()["ackId"] == 0
    r2 = client.post("/services/collector/event", json={**ev, "event_id": "ev-ack-2"}, headers={"X-Splunk-Request-Channel": "chan-1"})
    assert r2.json()["ackId"] == 1
    assert "ackId" not in client.post("/services/collector/event", json={**ev, "event_id": "ev-ack-3"}).json()
    a = client.post("/services/collector/ack", json={"acks": [0, 1, 7]}, headers={"X-Splunk-Request-Channel": "chan-1"}).json()
    assert a == {"acks": {"0": True, "1": True, "7": False}}
    assert client.post("/services/collector/ack", json={"acks": [0]}, headers={"X-Splunk-Request-Channel": "other"}).json()["acks"]["0"] is False
    assert client.get("/services/collector/health").json()["code"] == 17


def test_ddl_and_init_store_and_validator(env, capsys, tmp_path, monkeypatch):
    from integration360.cli import main
    assert main(["ddl", "--dialect", "oracle"]) == 0
    out = capsys.readouterr().out
    assert "CREATE TABLE i360_event" in out and "VARCHAR2(80 CHAR)" in out and "CREATE INDEX ix_i360_event_dag" in out and "CREATE TABLE i360_lineage_edge" in out
    assert main(["init-store"]) == 0 and "i360_event" in capsys.readouterr().out
    from integration360.config import reset_settings, settings
    from integration360.rules import validate
    (tmp_path / "rules.yml").write_text("retention: {events_days: -1, bogus_days: 3}\n")
    monkeypatch.setenv("I360_RULES_FILE", str(tmp_path / "rules.yml"))
    reset_settings()
    text = "\n".join(validate(settings()))
    assert "retention.events_days" in text and "retention.bogus_days" in text
    reset_settings()


def test_plain_oracle_url_is_read_as_the_oracledb_driver():
    from integration360.store.db import normalize_url
    assert normalize_url("oracle://u:p@h:1521/?service_name=svc") == "oracle+oracledb://u:p@h:1521/?service_name=svc"
    assert normalize_url("oracle+cx_oracle://u:p@h:1521/?service_name=svc") == "oracle+oracledb://u:p@h:1521/?service_name=svc"
    assert normalize_url("oracle+oracledb://u:p@h:1521/?service_name=svc") == "oracle+oracledb://u:p@h:1521/?service_name=svc"
    assert normalize_url("sqlite:///./x.db") == "sqlite:///./x.db"


def test_store_check_names_the_driver_problem_instead_of_crashing(monkeypatch, tmp_path):
    """A store URL for a driver that is not installed: the admin reports it in one line and moves on."""
    from integration360.admin import check
    from integration360.config import reset_settings
    monkeypatch.setenv("I360_STORE_URL", "oracle+cx_oracle_missing://u:p@h:1521/?service_name=svc")
    reset_settings()
    r = check("store")
    assert r["ok"] is False and "store does not answer" in r["detail"] and "u:p" not in r["detail"]
    monkeypatch.setenv("I360_STORE_URL", f"sqlite:///{tmp_path}/s.db")
    reset_settings()
    assert check("store")["ok"] is True
    reset_settings()


def test_store_defaults_to_cp360s_database_and_reuses_its_tables(monkeypatch, tmp_path):
    """Integration 360 is part of CP 360: beside CP_CATALOG_DB_DSN the store is that database, and the i360_* tables CP 360
    created (same columns, one fewer on notes) are reused with the missing column added."""
    from integration360.config import Settings, cp360_store_url, reset_settings
    monkeypatch.delenv("I360_STORE_URL", raising=False)
    monkeypatch.setenv("CP_CATALOG_DB_DSN", "cp_app/s3cr%t@db-host:1521/svc1")
    assert cp360_store_url() == "oracle+oracledb://cp_app:s3cr%25t@db-host:1521/?service_name=svc1"
    assert Settings.from_env().store_url == cp360_store_url()
    monkeypatch.setenv("I360_STORE_URL", "sqlite:///x.db")
    assert Settings.from_env().store_url == "sqlite:///x.db"          # an explicit store wins
    monkeypatch.delenv("CP_CATALOG_DB_DSN"); monkeypatch.delenv("I360_STORE_URL")
    assert Settings.from_env().store_url.startswith("sqlite:///")
    # a database where CP 360 already made i360_note without business_date
    from sqlalchemy import create_engine, inspect, text
    url = f"sqlite:///{tmp_path}/cp360.db"
    e = create_engine(url)
    with e.begin() as c:
        c.execute(text("CREATE TABLE i360_note (note_id VARCHAR(40) PRIMARY KEY, dag_id VARCHAR(200) NOT NULL, finding_key VARCHAR(400), root_cause VARCHAR(2000), action VARCHAR(2000), author VARCHAR(100), created_at TIMESTAMP)"))
    from integration360.store import db, repo
    db.reset_engine(url)
    cols = {c["name"] for c in inspect(db.engine()).get_columns("i360_note")}
    assert "business_date" in cols and "root_cause" in cols
    nid = repo.add_note("swp_cash_processing", "trailer short", "provider resends", "", None, "2026-12-16")
    assert any(n["note_id"] == nid and n["business_date"] == "2026-12-16" for n in repo.notes("swp_cash_processing"))
    assert db.ensure_columns(db.engine()) == []                       # idempotent
    reset_settings()
