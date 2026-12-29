"""A correction is remembered: the registry row as last observed against the row now, and the reruns of a date, so the
pipeline's history says which date was corrected, which file, from what to what."""
from datetime import datetime

from conftest import BD


def _fix(sources, **changes):
    reg = sources.source.tables["FILE_REGISTRY"]
    for r in reg:
        if r["file_name"] in changes:
            r.update(changes[r["file_name"]])


def test_a_corrected_file_is_tagged_on_the_date_with_before_and_after(client, sources, observed):
    # first observation stored the states; nothing is a correction yet
    assert client.get("/integration360/corrections", params={"days": 5}).json()["corrections"] == []
    # the quarantined cash file is re-dropped, corrected, and archives with 15204 rows; retry count up by one
    _fix(sources, RECCASHACTIVITIES={"status": "ARCHIVED", "error_code": None, "error_detail": None, "retry_count": 1, "raw_row_count": 15204, "trailer_row_count": 15204,
                                    "load_start_ts": datetime(2026, 12, 18, 9, 0), "load_end_ts": datetime(2026, 12, 18, 9, 5), "archive_ts": datetime(2026, 12, 18, 9, 5)})
    from integration360.engine.observe import observe
    res = observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 9, 30))
    cs = res["corrections"]
    assert len(cs) == 1 and cs[0]["kind"] == "corrected_file" and cs[0]["file_name"] == "RECCASHACTIVITIES" and cs[0]["dag_id"] == "swp_cash_processing"
    assert cs[0]["before_status"] == "QUARANTINED" and cs[0]["after_status"] == "ARCHIVED" and cs[0]["before_error_code"] == "TRAILER_COUNT_MISMATCH" and cs[0]["after_error_code"] is None
    assert cs[0]["before_retry"] == 0 and cs[0]["after_retry"] == 1 and cs[0]["after_rows"] == 15204
    assert cs[0]["detail"] == "RECCASHACTIVITIES: was QUARANTINED (TRAILER_COUNT_MISMATCH), now ARCHIVED, retry 0 to 1"
    # the API lists it, and the history row for the date is tagged
    api = client.get("/integration360/corrections", params={"days": 400, "dag_id": "swp_cash_processing"}).json()["corrections"]   # detected_at is the replayed clock, not today
    assert len(api) == 1 and api[0]["file_name"] == "RECCASHACTIVITIES"
    h = client.get("/integration360/history", params={"days": 31}).json()["dags"]["swp_cash_processing"]
    row = next(r for r in h if r["business_date"] == BD)
    assert row["corrections"] == 1 and row["corrected_files"] == ["RECCASHACTIVITIES"] and row["correction_kinds"] == ["corrected_file"]
    # observing again with nothing changed adds nothing
    assert observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 10, 0))["corrections"] == []
    # a reload: archived again with another row count
    _fix(sources, RECCASHACTIVITIES={"raw_row_count": 15210, "trailer_row_count": 15210, "archive_ts": datetime(2026, 12, 18, 11, 0)})
    again = observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 11, 30))["corrections"]
    assert len(again) == 1 and again[0]["kind"] == "reloaded" and again[0]["before_rows"] == 15204 and again[0]["after_rows"] == 15210


def test_a_second_run_for_the_date_is_a_rerun(client, sources, observed):
    from integration360.ingest.write import ingest_airflow
    from integration360.engine.observe import observe
    ingest_airflow({"kind": "run", "dag_id": "swp_cash_processing", "run_id": "manual__rerun_1", "state": "success", "start_date": f"{BD}T10:00:00+00:00", "end_date": f"{BD}T10:20:00+00:00",
                    "logical_date": f"{BD}T10:00:00+00:00", "business_date": BD})
    res = observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 12, 0))
    rr = [c for c in res["corrections"] if c["kind"] == "rerun"]
    assert len(rr) == 1 and rr[0]["dag_id"] == "swp_cash_processing" and rr[0]["before_status"] == "failed" and rr[0]["after_status"] == "success" and rr[0]["run_key"].endswith("manual__rerun_1")
    assert "run 2 for the date" in rr[0]["detail"]
    # recorded once
    assert [c for c in observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 12, 5))["corrections"] if c["kind"] == "rerun"] == []
    # a backfill job for the date, days later, is a backfill: Airflow's run id says so, and so does a manual run two days after the date
    ingest_airflow({"kind": "run", "dag_id": "swp_cash_processing", "run_id": "backfill__2026-12-16T04:00:00+00:00", "state": "success", "start_date": "2026-12-20T15:00:00+00:00",
                    "end_date": "2026-12-20T15:20:00+00:00", "logical_date": f"{BD}T04:00:00+00:00", "business_date": BD})
    bf = [c for c in observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 20, 16, 0))["corrections"] if c["kind"] == "backfill"]
    assert len(bf) == 1 and bf[0]["run_key"].endswith("backfill__2026-12-16T04:00:00+00:00") and bf[0]["detail"].startswith("backfill run 3 for the date, started 2026-12-20")


def test_an_unchanged_failure_is_not_a_correction_and_old_empty_ones_are_purged(sources):
    """A quarantined file seen again with the same error is the same failure; None and "" are the same error code."""
    from datetime import datetime
    from integration360.engine.corrections import detect_files
    from integration360.store import repo
    bd = "2026-12-10"
    row = {"business_date": bd, "file_name": "ASSETOPTFIELDS", "status": "QUARANTINED", "error_code": "ZERO_ROWS_NOT_ALLOWED", "retry_count": 0,
           "file_row_count": 0, "raw_row_count": None, "archive_ts": None}
    detect_files(bd, [row], lambda fn: "bbh_file_ingestion", now=datetime(2026, 12, 11, 2, 0))
    again = dict(row, error_code=None)
    repo.save_file_states([{"dag_id": "bbh_file_ingestion", "business_date": bd, "file_name": "ASSETOPTFIELDS", "status": "QUARANTINED", "error_code": "",
                            "retry_count": 0, "file_row_count": 0, "raw_row_count": None, "archive_ts": None}])
    assert detect_files(bd, [again], lambda fn: "bbh_file_ingestion", now=datetime(2026, 12, 12, 2, 0)) == []
    # what an earlier version wrote for such a non-change is dropped once
    repo.save_correction({"correction_key": "file:x:1", "kind": "corrected_file", "dag_id": "bbh_file_ingestion", "business_date": bd, "file_name": "ASSETOPTFIELDS",
                          "before_status": "QUARANTINED", "after_status": "QUARANTINED", "before_error_code": "", "after_error_code": None, "before_retry": 0, "after_retry": 0,
                          "before_rows": None, "after_rows": None, "run_key": None, "detail": "x", "detected_at": datetime(2026, 12, 12, 2, 0)})
    assert repo.purge_empty_corrections() == 1 and repo.purge_empty_corrections() == 0
