"""One ingestion DAG for every file pipeline, running every 15 minutes with no business date of its own, and one transformation
DAG: a pipeline's run for a date is the run whose window covers its files' load timestamps; verdicts, history and the pipelines
answer per pipeline, so sharing a DAG does not merge the pipelines."""
import dataclasses
from datetime import datetime

from conftest import BD


def _runs(dag, times):
    return [{"run_key": f"{dag}:scheduled__{i}", "dag_id": dag, "run_id": f"scheduled__{i}", "state": "success", "source": "airflow", "business_date": None,
             "started_at": st, "ended_at": en, "received_at": en} for i, (st, en) in enumerate(times)]


def test_run_for_files_picks_the_run_whose_window_covers_the_load():
    from integration360.services.correlation import run_for_files
    runs = _runs("bbh_file_ingestion", [(datetime(2026, 12, 17, 4, 0), datetime(2026, 12, 17, 4, 1)), (datetime(2026, 12, 17, 4, 15), datetime(2026, 12, 17, 4, 16)),
                                        (datetime(2026, 12, 17, 4, 30), datetime(2026, 12, 17, 4, 32)), (datetime(2026, 12, 17, 4, 45), datetime(2026, 12, 17, 4, 46))])
    reg = [{"file_name": "RECCASHACTIVITIES", "load_start_ts": datetime(2026, 12, 17, 4, 30, 40), "load_end_ts": datetime(2026, 12, 17, 4, 31, 10), "archive_ts": datetime(2026, 12, 17, 4, 31, 12)},
           {"file_name": "CUSTODYNOSTROPOSITIONS", "load_start_ts": datetime(2026, 12, 17, 4, 31, 20), "load_end_ts": datetime(2026, 12, 17, 4, 31, 50), "archive_ts": datetime(2026, 12, 17, 4, 31, 52)}]
    assert run_for_files(runs, "bbh_file_ingestion", BD, reg)["run_id"] == "scheduled__2"
    # no registry timestamps: the run that names the date, else the one started on the date (the files for BD loaded on the 17th)
    assert run_for_files(runs, "bbh_file_ingestion", "2026-12-17", [])["run_id"] == "scheduled__3"
    assert run_for_files(runs, "bbh_file_ingestion", BD, []) is None


def test_shared_dag_keeps_the_pipelines_apart(client, sources, observed, monkeypatch):
    from integration360.engine.observe import observe
    from integration360.ingest.write import ingest_airflow
    from integration360.store import repo
    s = client.app.state.settings
    shared = [dataclasses.replace(p, dag_id="bbh_file_ingestion", transformation_dag_id="bbh_transformation_dag") if p.channel == "file" else p for p in s.pipelines]
    monkeypatch.setattr(s, "pipelines", shared)
    # the ingestion DAG ran four times in the night of the 17th (the fixture's files for the 16th load then); cash's files loaded
    # during the third run, positions' during the first; the runs carry no business date of their own
    for i, (st, en) in enumerate([("04:00:00", "04:01:10"), ("04:15:00", "04:16:05"), ("04:30:00", "04:32:00"), ("04:45:00", "04:46:00")]):
        ingest_airflow({"kind": "run", "dag_id": "bbh_file_ingestion", "run_id": f"scheduled__2026-12-17T{st}+00:00", "state": "success", "start_date": f"2026-12-17T{st}+00:00", "end_date": f"2026-12-17T{en}+00:00",
                        "logical_date": f"2026-12-17T{st}+00:00", "business_date": None})
    ingest_airflow({"kind": "run", "dag_id": "bbh_transformation_dag", "run_id": "manual__t1", "state": "success", "start_date": f"{BD}T05:00:00+00:00", "end_date": f"{BD}T05:08:00+00:00",
                    "logical_date": f"{BD}T05:00:00+00:00", "business_date": BD})
    res = observe(sources, [BD], s, now=datetime(2026, 12, 17, 12, 0))
    by = {v["pipeline_id"]: v for v in res["verdicts"]}
    assert by["file-cash"]["dag_id"] == "bbh_file_ingestion" and by["file-pos"]["dag_id"] == "bbh_file_ingestion"
    # verdicts are kept per pipeline, not per dag
    vs = repo.verdicts(business_date=BD)
    assert sum(1 for v in vs if v["dag_id"] == "bbh_file_ingestion") >= 2
    # history answers per pipeline id; the ingestion dag's own key is not a merge of them
    h = client.get("/integration360/history", params={"days": 31}).json()["dags"]
    assert "file-cash" in h and "file-pos" in h and "bbh_file_ingestion" not in h
    cash = next(r for r in h["file-cash"] if r["business_date"] == BD)
    assert cash["run_key"].startswith("bbh_file_ingestion:") and "04:30:00" in cash["run_key"]       # the run that loaded cash's files
    pos = next(r for r in h["file-pos"] if r["business_date"] == BD)
    assert "04:15:00" in pos["run_key"]        # positions loaded 04:10 to 04:19: the 04:15 run covers more of it than the 04:00 one
    # the night as stages: the ingestion run that loaded the files, then the transformation run, each with its own time taken
    roles = [x["role"] for x in pos["stages"]]
    assert roles == ["ingestion", "transformation"]
    ing, tr = pos["stages"]
    assert ing["dag_id"] == "bbh_file_ingestion" and ing["duration_s"] == 65.0 and tr["dag_id"] == "bbh_transformation_dag" and tr["duration_s"] == 480.0
    assert pos["ingestion_s"] == 65.0 and pos["transformation_s"] == 480.0 and pos["duration_s"] == 545.0
    # /pipelines carries a per-pipeline map with the dag ids the UI needs
    p = client.get("/integration360/pipelines", params={"days": 14}).json()["pipelines"]
    assert p["file-cash"]["dag_id"] == "bbh_file_ingestion" and p["file-cash"]["transformation_dag_id"] == "bbh_transformation_dag" and p["file-cash"]["verdict"]["business_date"] == BD
    # a pipeline id works where a dag id did: the live read, the reconciliation, the rules
    assert client.get(f"/integration360/live/file-cash?date={BD}").json()["dag_id"] == "bbh_file_ingestion"
    assert any(r["pipeline_id"] == "file-cash" for r in client.get("/integration360/recon", params={"date": BD, "dag_id": "file-cash"}).json()["rows"])


def test_time_travel_keeps_the_pipelines_on_a_shared_dag_apart(client, sources, observed, monkeypatch):
    """Eleven file pipelines share one ingestion DAG: each must see its own verdicts and its own files' counts, not the last
    pipeline judged (the screen showed every pipeline waiting for the parties feeds)."""
    from integration360.engine.observe import observe
    from integration360.engine.timeline import timelines
    from integration360.store import repo
    s = client.app.state.settings
    shared = [dataclasses.replace(p, dag_id="bbh_file_ingestion", transformation_dag_id="bbh_transformation_dag") if p.channel == "file" else p for p in s.pipelines]
    monkeypatch.setattr(s, "pipelines", shared)
    observe(sources, [BD], s, now=datetime(2026, 12, 17, 12, 0))
    pos = next(p for p in shared if p.id == "file-pos"); cash = next(p for p in shared if p.id == "file-cash")
    vh_pos = repo.verdict_history("bbh_file_ingestion", BD, "file-pos"); vh_cash = repo.verdict_history("bbh_file_ingestion", BD, "file-cash")
    assert vh_pos and vh_cash and vh_pos[-1]["pipeline_id"] == "file-pos" and vh_cash[-1]["pipeline_id"] == "file-cash"
    assert vh_cash[-1]["status"] == "red" and "RECCASHACTIVITIES" in (vh_cash[-1]["reason"] or "") and "RECCASHACTIVITIES" not in (vh_pos[-1]["reason"] or "")
    rh_pos = {r["interface"] for r in repo.recon_history("bbh_file_ingestion", BD, "file-pos", pos.interfaces)}
    assert "EOD_POSITIONS" in rh_pos and "RECCASHACTIVITIES" not in rh_pos
    t = {x["pipeline_id"]: x for x in timelines([pos, cash], BD)["pipelines"]}
    assert t["file-pos"]["now"]["verdict"]["reason"] != t["file-cash"]["now"]["verdict"]["reason"]
    assert all(e["interface"] in {i.upper() for i in cash.interfaces} for e in t["file-cash"]["events"] if e["kind"] == "counts")
    # judged again with nothing changed: no new line for either
    n = len(repo.verdict_history("bbh_file_ingestion", BD, "file-pos"))
    observe(sources, [BD], s, now=datetime(2026, 12, 17, 13, 0))
    assert len(repo.verdict_history("bbh_file_ingestion", BD, "file-pos")) == n


def test_date_control_run_ids_pin_the_runs_before_any_timestamp_guess():
    """DATE_CONTROL carries INGESTION_DAG_RUN_ID and TRANSFORMATION_DAG_RUN_ID: the hub's own statement of which run worked the
    date. When it names them, they win over the load-timestamp match; when it does not, the match stands."""
    from integration360.config import settings
    from integration360.services.correlation import correlate, run_named
    runs = _runs("bbh_file_ingestion", [(datetime(2026, 12, 17, 4, 0), datetime(2026, 12, 17, 4, 1)), (datetime(2026, 12, 17, 4, 15), datetime(2026, 12, 17, 4, 16)),
                                        (datetime(2026, 12, 17, 4, 30), datetime(2026, 12, 17, 4, 32))])
    runs += [{"run_key": "bbh_transformation_dag:manual__t1", "dag_id": "bbh_transformation_dag", "run_id": "manual__t1", "state": "success", "source": "airflow",
              "business_date": "2026-12-10", "started_at": datetime(2026, 12, 17, 5, 0), "ended_at": datetime(2026, 12, 17, 5, 8), "received_at": datetime(2026, 12, 17, 5, 8)}]
    reg = [{"file_name": "EOD_POSITIONS", "load_start_ts": datetime(2026, 12, 17, 4, 30, 40), "load_end_ts": datetime(2026, 12, 17, 4, 31, 10), "archive_ts": datetime(2026, 12, 17, 4, 31, 12)}]
    p = dataclasses.replace(next(x for x in settings().pipelines if x.id == "file-pos"), dag_id="bbh_file_ingestion", transformation_dag_id="bbh_transformation_dag")
    assert run_named(runs, "scheduled__1", "bbh_file_ingestion")["run_id"] == "scheduled__1" and run_named(runs, "", "x") is None and run_named(runs, "nope", "x") is None
    # the timestamps say the third run loaded the file; DATE_CONTROL says the second worked the date, and the transformation run it names
    # carries another business date in its own conf: both are taken as the hub states them
    gate = {"date_control_detail": {"status": "COMPLETE", "ingestion_run_id": "scheduled__1", "transformation_run_id": "manual__t1"}}
    ctx = correlate(p, BD, runs=runs, tasks=[], tests=[], registry=reg, gate=gate)
    assert ctx["run"]["run_id"] == "scheduled__1" and ctx["transformation_run"]["run_id"] == "manual__t1"
    # without DATE_CONTROL the load timestamps decide, and the transformation run is the one that names the date (none here)
    ctx = correlate(p, BD, runs=runs, tasks=[], tests=[], registry=reg, gate={"date_control_detail": None})
    assert ctx["run"]["run_id"] == "scheduled__2" and ctx["transformation_run"] is None
