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


def test_collect_reports_its_progress(client, sources, observed):
    """A window of a month looks stuck without it: the collection tells the caller when the pull is done and after each date."""
    from datetime import datetime
    from integration360.engine.collect import collect
    seen = []
    res = collect(sources, ["2026-12-15", "2026-12-16"], datetime(2026, 12, 14), mode="initial", requested_by="test", progress=lambda st, info: seen.append((st, info)))
    assert res["status"] == "succeeded"
    stages = [st for st, _ in seen]
    assert stages[0] == "start" and "pulled" in stages and stages.index("pulled") < stages.index("observed") and stages.count("observed") == 2 and "failed" not in stages
    assert any(st == "pulling" and i.get("source") == "airflow" for st, i in seen) and any(st == "pulled_source" for st, _ in seen)
    assert seen[0][1]["dates"] == 2 and "seconds" in next(i for st, i in seen if st == "pulled")
    obs = [i for st, i in seen if st == "observed"]
    assert obs[0]["date"] == "2026-12-15" and obs[0]["n"] == 1 and obs[0]["of"] == 2 and obs[1]["verdicts"] >= 1 and "red" in obs[1]


def test_collect_cli_prints_a_bar_on_a_terminal_and_lines_elsewhere(capsys):
    from integration360.cli import _progress_printer
    tell = _progress_printer(tty=True)
    tell("start", {"collection_id": "col_x", "dates": 3, "since": "2026-11-20T00:00:00", "sources": ["airflow", "oracle_control"]})
    tell("pulling", {"source": "airflow"}); tell("pulling", {"source": "airflow", "fetched": 900, "written": 400}); tell("pulled_source", {"source": "airflow", "n": 900})
    tell("pulled", {"airflow_events": 900, "dbt_runs": 0, "seconds": 12.5})
    tell("observed", {"date": "2026-12-16", "n": 1, "of": 3, "verdicts": 16, "red": 2, "gaps": 0, "seconds": 3.2})
    tell("failed", {"date": "2026-12-17", "n": 2, "of": 3, "error": "observe 2026-12-17: ValueError: x", "seconds": 0.4})
    tell("observed", {"date": "2026-12-18", "n": 3, "of": 3, "verdicts": 16, "red": 0, "gaps": 1, "seconds": 2.9})
    out = capsys.readouterr().out
    assert "\r" in out and "[#########" in out and "  1/3" in out and "eta" in out and "writing 400/900" in out
    assert out.rstrip().endswith("done: 32 verdicts, 2 red, 1 dates failed, 0s in all")
    tell = _progress_printer(tty=False)
    tell("pulled", {"airflow_events": 9, "seconds": 1.0}); tell("observed", {"date": "2026-12-16", "n": 1, "of": 1, "verdicts": 16, "red": 2, "gaps": 0, "seconds": 3.2})
    out = capsys.readouterr().out
    assert "\r" not in out and "[" not in out and "  1/1  2026-12-16 verdicts=16 red=2" in out and "done: 16 verdicts" in out


def test_config_files_resolve_to_the_host_copy_then_the_vendored_one(tmp_path, monkeypatch):
    """Run from inside a host application the package is vendored into, config/pipelines.yml is not under that root: the
    host's config/integration360/ copy wins, then the package's own config/."""
    import shutil
    from integration360 import config as cfg
    pkg = tmp_path / "vendored" / "integration360"; (pkg / "config").mkdir(parents=True)     # the package as a host vendors it: with its config/ inside
    shutil.copy(cfg.ROOT / "config" / "pipelines.yml", pkg / "config" / "pipelines.yml")
    monkeypatch.setattr(cfg, "PKG", pkg)
    monkeypatch.setattr(cfg, "ROOT", tmp_path)                 # a root with no config/ of its own
    p = cfg.config_path("config/pipelines.yml")
    assert p == pkg / "config" / "pipelines.yml" and p.exists()
    assert len(cfg.load_pipelines("config/pipelines.yml")) > 0
    beside = pkg.parent / "config" / "integration360"; beside.mkdir(parents=True)     # the host's copy beside the package wins
    (beside / "pipelines.yml").write_text("pipelines:\n  - id: beside\n    name: Beside\n    channel: file\n    dag_id: d\n")
    assert [x.id for x in cfg.load_pipelines("config/pipelines.yml")] == ["beside"]
    (beside / "pipelines.yml").unlink()
    host = tmp_path / "config" / "integration360"; host.mkdir(parents=True)
    (host / "pipelines.yml").write_text("pipelines:\n  - id: only\n    name: Only\n    channel: file\n    dag_id: d\n")
    assert cfg.config_path("config/pipelines.yml") == host / "pipelines.yml"
    assert [x.id for x in cfg.load_pipelines("config/pipelines.yml")] == ["only"]
    assert cfg.config_path(str(tmp_path / "x.yml")) == tmp_path / "x.yml"


def test_open_dates_are_judged_again_by_the_next_collection(env):
    """A date whose last verdict was amber (waiting for files) is observed again, so it can turn 'not arrived' with no registry change."""
    from integration360.store import repo
    repo.save_verdict({"dag_id": "d", "pipeline_id": "file-pos", "business_date": "2026-12-23", "channel": "file", "domain": "Accounting", "completeness": "partial",
                       "timeliness": "pending", "correctness": "clean", "status": "amber", "closed": "open", "reason": "waiting for 5 files", "detail_json": {}})
    repo.save_verdict({"dag_id": "d", "pipeline_id": "file-pos", "business_date": "2026-12-22", "channel": "file", "domain": "Accounting", "completeness": "complete",
                       "timeliness": "on_time", "correctness": "clean", "status": "green", "closed": "closed", "reason": "", "detail_json": {}})
    repo.save_verdict({"dag_id": "d", "pipeline_id": "api-status", "business_date": "2026-12-23", "channel": "api", "domain": "Non-accounting", "completeness": "unknown",
                       "timeliness": "unknown", "correctness": "unknown", "status": "none", "closed": "n/a", "reason": "channel not live yet", "detail_json": {}})
    assert repo.open_dates(14, "2026-12-28") == ["2026-12-23"]
    assert repo.open_dates(14, "2026-12-22") == []     # a date after 'today' is not re-judged
