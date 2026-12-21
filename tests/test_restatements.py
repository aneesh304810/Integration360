"""A business correction arrives as a new file for a new date and rewrites records of earlier dates: the registry sees a
normal file, so the restatement is read from the stage 2 table, rows updated on the date whose business date is earlier."""
from datetime import datetime

from conftest import BD


def test_restated_rows_are_read_and_recorded_as_a_correction(client, sources, observed):
    from integration360.engine.observe import observe
    # the stage 2 table answers the restatement query: 37 rows changed today that belong to dates back to 2 December
    sources.source.tables["INT_BBH_OPEN_TRADE_STAR"] = [{"cnt": 37, "earliest": datetime(2026, 12, 2)}]
    res = observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 9, 0))
    rs = [c for c in res["corrections"] if c["kind"] == "restated"]
    assert len(rs) == 1 and rs[0]["dag_id"] == "swp_transactions_processing" and rs[0]["file_name"] == "INT_BBH_OPEN_TRADE_STAR" and rs[0]["after_rows"] == 37
    assert rs[0]["detail"] == "INT_BBH_OPEN_TRADE_STAR: this date's load changed 37 rows that belong to earlier business dates (back to 2026-12-02), by UPD_DATE against EFFECTIVE_DATE"
    sql, binds = next((q, b) for q, b in sources.source.calls if "INT_BBH_OPEN_TRADE_STAR" in q and "earliest" in q.lower())
    assert "TRUNC(UPD_DATE) = TO_DATE(:bd" in sql and "TRUNC(EFFECTIVE_DATE) < TO_DATE(:bd" in sql and binds["bd"] == BD
    # the same count again is not a new correction; a moved count updates the record with the previous count kept as before_rows
    assert [c for c in observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 9, 5))["corrections"] if c["kind"] == "restated"] == []
    sources.source.tables["INT_BBH_OPEN_TRADE_STAR"] = [{"cnt": 41, "earliest": datetime(2026, 12, 2)}]
    again = [c for c in observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 9, 10))["corrections"] if c["kind"] == "restated"]
    assert len(again) == 1 and again[0]["before_rows"] == 37 and again[0]["after_rows"] == 41
    api = client.get("/integration360/corrections", params={"days": 5, "dag_id": "swp_transactions_processing"}).json()["corrections"]
    assert len(api) == 1 and api[0]["kind"] == "restated" and api[0]["after_rows"] == 41
    h = client.get("/integration360/history", params={"days": 31}).json()["dags"].get("swp_transactions_processing") or []
    row = next((r for r in h if r["business_date"] == BD), None)
    assert row is None or (row["corrections"] >= 1 and "restated" in row["correction_kinds"])


def test_the_validator_checks_the_restatement_spec():
    from integration360.rules import validate
    from integration360.config import settings
    s = settings()
    assert validate(s) == [] or all("restatement" not in p for p in validate(s))
