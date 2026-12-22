"""Time travel: every observation of a date is remembered when it changed something, and a moment can be replayed."""
from datetime import datetime

from conftest import BD


def _fix(sources, **changes):
    for r in sources.source.tables["FILE_REGISTRY"]:
        if r["file_name"] in changes:
            r.update(changes[r["file_name"]])


def test_history_is_appended_only_when_something_changed(client, sources, observed):
    from integration360.engine.observe import observe
    from integration360.store import repo
    first = repo.verdict_history("swp_cash_processing", BD)
    assert len(first) == 1 and first[0]["status"] == "red"
    rh = repo.recon_history("swp_cash_processing", BD)
    assert {r["interface"] for r in rh} >= {"RECCASHACTIVITIES"} and all(r["observed_at"] for r in rh)
    # nothing changed: nothing appended
    observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 17, 12, 0))
    assert len(repo.verdict_history("swp_cash_processing", BD)) == 1 and len(repo.recon_history("swp_cash_processing", BD)) == len(rh)
    # the quarantined file is corrected: the verdict and the counts both get a new line
    _fix(sources, RECCASHACTIVITIES={"status": "ARCHIVED", "error_code": None, "error_detail": None, "retry_count": 1, "raw_row_count": 15204, "trailer_row_count": 15204,
                                    "load_start_ts": datetime(2026, 12, 18, 9, 0), "load_end_ts": datetime(2026, 12, 18, 9, 5), "archive_ts": datetime(2026, 12, 18, 9, 5)})
    observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 9, 30))
    vh = repo.verdict_history("swp_cash_processing", BD)
    assert len(vh) == 2 and vh[1]["computed_at"] == datetime(2026, 12, 18, 9, 30)
    assert len(repo.recon_history("swp_cash_processing", BD)) == len(rh) + 1


def test_timeline_replays_a_moment_and_diffs_it_against_now(client, sources, observed):
    from integration360.engine.observe import observe
    _fix(sources, RECCASHACTIVITIES={"status": "ARCHIVED", "error_code": None, "error_detail": None, "retry_count": 1, "raw_row_count": 15204, "trailer_row_count": 15204,
                                    "load_start_ts": datetime(2026, 12, 18, 9, 0), "load_end_ts": datetime(2026, 12, 18, 9, 5), "archive_ts": datetime(2026, 12, 18, 9, 5)})
    observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 9, 30))
    client.post("/integration360/note", json={"dag_id": "swp_cash_processing", "business_date": BD, "root_cause": "trailer short by six rows", "action": "sender re-sent", "author": ""})
    t = client.get("/integration360/timeline/swp_cash_processing", params={"date": BD}).json()
    kinds = [e["kind"] for e in t["events"]]
    assert all(t["events"][i]["at"] <= t["events"][i + 1]["at"] for i in range(len(t["events"]) - 1))
    assert "verdict" in kinds and "counts" in kinds and "correction" in kinds and "run" in kinds and "note" in kinds
    assert t["first_seen"] and t["last_seen"] >= t["first_seen"] and len(t["moments"]) == len(t["events"])
    # now: the corrected state
    cash = next(c for c in t["now"]["counts"] if c["interface"] == "RECCASHACTIVITIES")
    assert cash["status"] == "ARCHIVED" and cash["loaded"] == 15204 and t["now"]["corrections"][0]["subkind"] == "corrected_file"
    # as of the first observation (the runs started before Integration 360 first looked): still quarantined, no correction yet
    first_at = next(e["at"] for e in t["events"] if e["kind"] == "counts")
    t2 = client.get("/integration360/timeline/swp_cash_processing", params={"date": BD, "as_of": first_at}).json()
    then = next(c for c in t2["as_of"]["counts"] if c["interface"] == "RECCASHACTIVITIES")
    assert then["status"] == "QUARANTINED" and then["loaded"] in (0, None) and t2["as_of"]["corrections"] == [] and t2["as_of"]["verdict"]["status"] == "red"
    d = t2["diff"]
    assert any(x["interface"] == "RECCASHACTIVITIES" and x["changed"]["status"] == {"from": "QUARANTINED", "to": "ARCHIVED"} for x in d["counts"])
    assert len(d["corrections_added"]) == 1 and d["corrections_added"][0]["subkind"] == "corrected_file"
    # two moments compared: first observation against the correction
    t3 = client.get("/integration360/timeline/swp_cash_processing", params={"date": BD, "as_of": "2026-12-18T09:30:00", "compare": first_at}).json()
    assert t3["compare"]["verdict"]["status"] == "red" and any(x["interface"] == "RECCASHACTIVITIES" for x in t3["diff"]["counts"])
    assert client.get("/integration360/timeline/swp_cash_processing", params={"date": "18-12-2026"}).status_code == 400


def test_timelines_cover_every_pipeline_with_one_set_of_moments(client, sources, observed):
    t = client.get("/integration360/timelines", params={"date": BD}).json()
    assert t["business_date"] == BD and len(t["pipelines"]) == len(client.app.state.settings.pipelines)
    seen = [p for p in t["pipelines"] if p["events"]]
    assert any(p["dag_id"] == "swp_cash_processing" for p in seen) and all(p["now"] is not None for p in t["pipelines"])
    assert t["moments"] == sorted(set(m for p in t["pipelines"] for m in [e["at"] for e in p["events"]]))
    first = t["moments"][0]
    t2 = client.get("/integration360/timelines", params={"date": BD, "as_of": first}).json()
    assert all(p["as_of"] is not None and p["diff"] is not None for p in t2["pipelines"])


def test_the_registrys_own_timestamps_give_the_earliest_moments(client, sources, observed):
    t = client.get("/integration360/timeline/swp_cash_processing", params={"date": BD}).json()
    files = [e for e in t["events"] if e["kind"] == "file"]
    assert t["file_moments"] == len(files) >= 2 and files[0]["status"] == "RECEIVED" and files[0]["at"] == "2026-12-17T04:30:00"
    q = next(e for e in files if e["status"] == "QUARANTINED")
    assert q["interface"] == "RECCASHACTIVITIES" and "TRAILER_COUNT_MISMATCH" in q["title"] and "db01.example" not in str(q["detail"]) and "hunter2" not in str(q["detail"])
    # the file moments come before the first observation, so standing at the first file moment shows no verdict yet
    t2 = client.get("/integration360/timeline/swp_cash_processing", params={"date": BD, "as_of": files[0]["at"]}).json()
    assert t2["as_of"]["verdict"] is None and t2["as_of"]["events_seen"] >= 1
