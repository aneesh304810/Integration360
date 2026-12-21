"""A correction is identified by movement, not by the calendar: a registry row that changed for an older business date, or a
pulled run for one, makes the collection observe that date again, so its verdict follows the fix."""
from datetime import datetime

from conftest import BD


def test_touched_dates_come_from_the_registry_timestamps(sources):
    # the fixture's rows carry stamps on 17 December; a cut before them lists the date, a cut after them does not
    assert sources.control.touched_dates(datetime(2026, 12, 17, 0, 0)) == [BD]
    assert sources.control.touched_dates(datetime(2026, 12, 18, 0, 0)) == []
    sql, binds = next((q, b) for q, b in sources.source.calls if "SELECT DISTINCT BUSINESS_DATE" in q)
    assert "RECEIVED_TS >= :s" in sql and "ARCHIVE_TS >= :s" in sql and binds == {"s": datetime(2026, 12, 17, 0, 0)}


def test_a_collection_reobserves_the_dates_a_correction_touched(client, sources, monkeypatch):
    # the nightly asks for one date; the registry moved for BD since the window start, so BD is observed too
    r = client.post("/integration360/collect", json={"dates": ["2026-12-18"], "mode": "scheduled", "requested_by": "airflow", "since_days": 2}).json()
    assert r["status"] == "succeeded" and BD in r["dates"] and r["pulled_json"]["reobserved"] == [BD] and "2026-12-18" in r["dates"]
    # the pulled Airflow runs carry business dates too: a rerun of an old date is enough on its own
    import integration360.engine.collect as col
    monkeypatch.setattr(col, "pull", lambda src, since: {"airflow_events": 1, "run_dates": ["2026-12-01"]})
    monkeypatch.setattr(sources.control, "touched_dates", lambda since: [])
    r2 = client.post("/integration360/collect", json={"dates": ["2026-12-18"], "mode": "scheduled"}).json()
    assert "2026-12-01" in r2["dates"] and r2["pulled_json"]["reobserved"] == ["2026-12-01"]
    # the initial load does not ask the registry (it covers its whole window) but still follows the pulled runs' dates
    r3 = client.post("/integration360/collect", json={"dates": ["2026-12-18"], "mode": "initial"}).json()
    assert r3["dates"] == ["2026-12-01", "2026-12-18"]
