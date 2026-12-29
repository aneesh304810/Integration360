"""The connector admin: values in, tested, kept in the secrets file, never shown back."""
import base64
import json
import os

import httpx
import pytest


def test_env_file_round_trip(tmp_path, env):
    from integration360 import admin
    p = tmp_path / ".env"
    p.write_text("# kept comment\nI360_TIMEZONE=UTC\nAIRFLOW_API_URL=http://old/api/v1\n")
    admin.write_env_file({"AIRFLOW_API_URL": "http://new/api/v1", "I360_ORACLE_PASSWORD": 'p@ss "word"', "I360_ORACLE_USER": "ro_user"}, p)
    text = p.read_text()
    assert "# kept comment" in text and "I360_TIMEZONE=UTC" in text and "AIRFLOW_API_URL=http://new/api/v1" in text and "http://old" not in text
    assert oct(p.stat().st_mode & 0o777) == "0o600"
    os.environ.pop("I360_ORACLE_PASSWORD", None)
    assert admin.load_env_file(p) == 4 and os.environ["I360_ORACLE_PASSWORD"] == 'p@ss "word"' and os.environ["I360_ORACLE_USER"] == "ro_user"
    cur = admin.current()
    assert cur["I360_ORACLE_PASSWORD"] == "set" and cur["I360_ORACLE_USER"] == "ro_user"
    with pytest.raises(ValueError):
        admin.apply({"NOT_A_SETTING": "x"}, persist=False)


def test_checks_say_what_they_found(env, dbt_dir, tmp_path, monkeypatch):
    from integration360 import admin
    from integration360.config import reset_settings
    monkeypatch.setenv("I360_DBT_ARTIFACTS", str(dbt_dir))
    monkeypatch.setenv("I360_LANDING_FOLDER", str(tmp_path / "landing"))
    monkeypatch.setenv("AIRFLOW_API_URL", "http://airflow.test/api/v1")
    monkeypatch.setenv("AIRFLOW_API_USER", "u")
    monkeypatch.setenv("AIRFLOW_API_PASSWORD", "p")
    reset_settings()
    assert admin.check("dbt")["ok"] and "1 run_results.json" in admin.check("dbt")["detail"]
    assert admin.check("landing")["ok"] and "2 .out file" in admin.check("landing")["detail"]
    assert admin.check("store")["ok"]
    assert admin.check("registry")["detail"] == "44 contract(s)"
    assert admin.check("oracle")["state"] == "off"
    assert admin.check("ingest")["state"] == "off"
    ok = httpx.MockTransport(lambda r: httpx.Response(200, json={"dags": [], "total_entries": 7}))
    r = admin.check("airflow", transport=ok)
    assert r["ok"] and "7 active DAG" in r["detail"] and "airflow.test" not in json.dumps(r)
    bad = httpx.MockTransport(lambda r: httpx.Response(401, json={}))
    assert admin.check("airflow", transport=bad)["state"] == "failed"
    monkeypatch.setenv("I360_DBT_ARTIFACTS", str(tmp_path / "nowhere"))
    reset_settings()
    assert admin.check("dbt")["state"] == "failed"
    reset_settings()


def test_admin_page_read_only_without_token_and_writable_with(client, tmp_path, monkeypatch):
    from integration360.config import reset_settings
    monkeypatch.delenv("I360_ADMIN_TOKEN", raising=False)
    monkeypatch.setenv("I360_SECRETS_FILE", str(tmp_path / "secrets.env"))
    reset_settings()
    page = client.get("/integration360/admin")
    assert page.status_code == 200 and "read-only" in page.text and "disabled" in page.text
    cfg = client.get("/integration360/admin/config").json()
    assert not cfg["writable"] and {c["key"] for c in cfg["connectors"]} >= {"oracle", "airflow", "dbt", "gateway", "landing", "ingest"}
    assert client.post("/integration360/admin/test/oracle").status_code == 403
    assert client.get("/integration360/admin/status").status_code == 200
    # with a token: wrong password refused, right one accepted, secrets never echoed
    monkeypatch.setenv("I360_ADMIN_TOKEN", "adm-1")
    reset_settings()
    assert client.post("/integration360/admin/test/dbt", headers={"Authorization": "Basic " + base64.b64encode(b"x:wrong").decode()}).status_code == 401
    auth = {"Authorization": "Basic " + base64.b64encode(b"ops:adm-1").decode()}
    r = client.post("/integration360/admin/config", headers=auth, json={"values": {"I360_LANDING_FOLDER": str(tmp_path / "landing2"), "I360_ORACLE_USER": "ro_user", "I360_ORACLE_PASSWORD": "s3cret"}})
    assert r.status_code == 200
    checks = {c["key"]: c for c in r.json()["checks"]}
    assert checks["landing"]["state"] == "failed" and checks["oracle"]["state"] == "off"
    saved = (tmp_path / "secrets.env").read_text()
    assert "I360_ORACLE_USER=ro_user" in saved and "s3cret" in saved and oct((tmp_path / "secrets.env").stat().st_mode & 0o777) == "0o600"
    cfg = client.get("/integration360/admin/config", headers=auth).json()
    pw = next(f for c in cfg["connectors"] for f in c["fields"] if f["env"] == "I360_ORACLE_PASSWORD")
    assert pw["value"] == "set" and "s3cret" not in json.dumps(cfg)
    assert "s3cret" not in client.get("/integration360/admin", headers=auth).text
    assert client.post("/integration360/admin/config", headers=auth, json={"values": {"EVIL": "x"}}).status_code == 400
    for k in ("I360_LANDING_FOLDER", "I360_ORACLE_USER", "I360_ORACLE_PASSWORD", "I360_ADMIN_TOKEN", "I360_SECRETS_FILE"):
        monkeypatch.delenv(k, raising=False)
    reset_settings()


def test_cli_admin_show_and_test(env, tmp_path, capsys, monkeypatch):
    from integration360.cli import main
    monkeypatch.setenv("I360_SECRETS_FILE", str(tmp_path / "none.env"))
    assert main(["admin", "show", "--only", "oracle,dbt"]) == 0
    out = capsys.readouterr().out
    assert "I360_ORACLE_USER" in out and "(empty)" in out and "I360_DBT_ARTIFACTS" in out
    assert main(["admin", "test", "--only", "store,registry,oracle"]) == 0
    out = capsys.readouterr().out
    assert "store" in out and "44 contract" in out and "not configured" in out


def test_airflow_metadata_database_reader(env, tmp_path, monkeypatch):
    """A SQLite stand-in with Airflow's two tables; the reader yields the same events as the REST pull."""
    from datetime import datetime

    from sqlalchemy import create_engine, text

    from integration360.adapters import AirflowDbReader
    from integration360.config import reset_settings
    url = f"sqlite:///{tmp_path}/airflow.db"
    e = create_engine(url)
    # the run happened a few hours ago, whatever today is: the admin check counts the last day
    T = (datetime.now() - __import__('datetime').timedelta(hours=6)).strftime('%Y-%m-%d %H:%M:%S')
    with e.begin() as c:
        c.execute(text("CREATE TABLE dag_run (dag_id TEXT, run_id TEXT, state TEXT, start_date DATETIME, end_date DATETIME, logical_date DATETIME, updated_at DATETIME, conf TEXT)"))
        c.execute(text("CREATE TABLE task_instance (dag_id TEXT, run_id TEXT, task_id TEXT, map_index INTEGER, state TEXT, try_number INTEGER, start_date DATETIME, end_date DATETIME, duration REAL)"))
        c.execute(text("INSERT INTO dag_run VALUES ('swp_taxlots_processing','scheduled__1','failed','" + T + "','" + T + "','" + T + "','" + T + "','{\"business_date\": \"20261216\"}')"))
        c.execute(text("INSERT INTO dag_run VALUES ('old_dag','r0','success','2026-11-01 04:00:00','2026-11-01 04:05:00','2026-11-01 04:00:00','2026-11-01 04:05:00',NULL)"))
        c.execute(text("INSERT INTO task_instance VALUES ('swp_taxlots_processing','scheduled__1','discover_work_items',-1,'success',1,'" + T + "','" + T + "',2.0)"))
        c.execute(text("INSERT INTO task_instance VALUES ('swp_taxlots_processing','scheduled__1','process_file',0,'failed',2,'" + T + "','" + T + "',295.0)"))
    # configured DAG ids that are not the deployed ones: nothing comes back, and the reason names what did run
    wrong = AirflowDbReader(url, dags=["swp_positions_processing"])
    assert wrong.pull(datetime(2026, 12, 1)) == []
    assert "swp_taxlots_processing (1)" in wrong.reason and "configured: swp_positions_processing" in wrong.reason and wrong.seen == {"swp_taxlots_processing": 1}
    rdr = AirflowDbReader(url)
    assert rdr.available and rdr.ping()["ok"] is True
    evs = rdr.pull(datetime(2026, 12, 1))
    assert rdr.reason == ""
    runs = [x for x in evs if x["kind"] == "run"]
    tasks = [x for x in evs if x["kind"] == "task"]
    assert len(runs) == 1 and runs[0]["business_date"] == "20261216" and runs[0]["state"] == "failed"
    assert len(tasks) == 2 and tasks[1]["state"] == "failed" and tasks[1]["try_number"] == 2 and tasks[1]["map_index"] == 0 and tasks[1]["error"] is None
    # the ingest path is the same one the REST pull and the callbacks use
    from integration360.ingest import ingest_airflow
    from integration360.store import repo
    for x in evs:
        ingest_airflow(x)
    run = repo.runs_for("swp_taxlots_processing", 5)[0]
    assert run["business_date"] == "2026-12-16" and any(t["state"] == "failed" for t in run["tasks"])
    # the admin connector and the sources wiring
    from integration360 import admin
    from integration360.adapters import Sources, FakeSource
    monkeypatch.setenv("AIRFLOW_DB_URL", url)
    reset_settings()
    chk = admin.check("airflow_db")
    assert chk["ok"] and "1 DAG run" in chk["detail"] and str(tmp_path) not in json.dumps(chk)
    from integration360.config import settings
    src = Sources(FakeSource({}), settings())
    assert isinstance(src.airflow, AirflowDbReader) and src.status()["airflow"]["via"] == "metadata database"
    monkeypatch.setenv("AIRFLOW_DB_URL", "postgresql+psycopg://u:p@nowhere.invalid:5432/airflow")
    reset_settings()
    bad = admin.check("airflow_db")
    assert bad["state"] == "failed" and "nowhere.invalid" not in json.dumps(bad)
    monkeypatch.delenv("AIRFLOW_DB_URL")
    reset_settings()


def test_setup_skips_user_and_password_after_a_url_dsn_and_survives_end_of_input(tmp_path, monkeypatch):
    """A DSN pasted as oracle+oracledb://user:pw@host/svc answers the user and password prompts; Ctrl+Z / EOF keeps what was entered."""
    import builtins, getpass
    from integration360 import admin as adm
    from integration360.cli import main
    for k in ("I360_ORACLE_DSN", "I360_ORACLE_USER", "I360_ORACLE_PASSWORD", "I360_ORACLE_SCHEMA", "I360_RAW_SCHEMA"):
        monkeypatch.setenv(k, "")       # recorded, so teardown puts the environment back after apply() has written into it
    asked, answers = [], iter(["oracle+oracledb://ctl_reader:pw1@ctl-host:2000/ctl", EOFError()])

    def fake_input(prompt):
        asked.append(prompt)
        v = next(answers)
        if isinstance(v, BaseException):
            raise v
        return v
    monkeypatch.setattr(builtins, "input", fake_input)
    monkeypatch.setattr(getpass, "getpass", lambda prompt: (asked.append(prompt), "")[1])
    monkeypatch.setattr(adm, "check", lambda key, transport=None: {"state": "ok", "detail": "stub", "ok": True})
    f = tmp_path / ".env"
    assert main(["admin", "setup", "--only", "oracle", "--file", str(f)]) == 0
    text = f.read_text()
    assert "I360_ORACLE_DSN=oracle+oracledb://ctl_reader:pw1@ctl-host:2000/ctl" in text
    assert not any("User id" in p or "Password" in p for p in asked)          # answered by the URL
    assert any("Control schema owner" in p for p in asked)                     # still asked: the owner may differ from the user
    from integration360.config import Settings, reset_settings
    s = Settings.from_env()
    assert (s.oracle_dsn, s.oracle_user, s.oracle_password) == ("ctl-host:2000/ctl", "ctl_reader", "pw1")
    reset_settings()


def test_setup_keeps_what_was_entered_when_interrupted(tmp_path, monkeypatch):
    import builtins, getpass
    from integration360 import admin as adm
    from integration360.cli import main
    for k in ("I360_ORACLE_DSN", "I360_ORACLE_USER", "I360_ORACLE_PASSWORD", "I360_ORACLE_SCHEMA", "I360_RAW_SCHEMA"):
        monkeypatch.setenv(k, "")       # recorded, so teardown puts the environment back after apply() has written into it
    answers = iter(["ctl-host:2000/ctl", "reader", KeyboardInterrupt()])

    def fake_input(prompt):
        v = next(answers)
        if isinstance(v, BaseException):
            raise v
        return v
    monkeypatch.setattr(builtins, "input", fake_input)
    monkeypatch.setattr(getpass, "getpass", fake_input)
    monkeypatch.setattr(adm, "check", lambda key, transport=None: {"state": "ok", "detail": "stub", "ok": True})
    f = tmp_path / ".env"
    assert main(["admin", "setup", "--only", "oracle", "--file", str(f)]) == 130
    text = f.read_text()
    assert "I360_ORACLE_DSN=ctl-host:2000/ctl" in text and "I360_ORACLE_USER=reader" in text
    from integration360.config import reset_settings
    reset_settings()


def test_check_results_never_carry_a_hostname():
    from integration360.admin import _r
    r = _r(False, "OperationalError: failed to resolve host 'airflow-db.some-project.svc': [Errno 11001] getaddrinfo failed")
    assert "some-project" not in r["detail"] and "<host>" in r["detail"] and "getaddrinfo" in r["detail"]
    assert _r(True, "connected; 3 DAG run(s) in the last day")["detail"] == "connected; 3 DAG run(s) in the last day"
