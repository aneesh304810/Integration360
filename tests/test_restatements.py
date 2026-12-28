"""A business correction (a position booked with the wrong quantity, corrected days later) arrives as a new file for a new
date and rewrites records of earlier dates. The registry sees a normal file, so the restatement is read from the stage 2 table:
rows updated on the date whose business date is earlier. The later date is tagged with what it rewrote; each earlier date is
tagged with what was rewritten of it, by which load, carried by which files."""
from datetime import datetime

from conftest import BD


def test_restated_rows_tag_the_later_date_and_the_earlier_dates(client, sources, observed):
    from integration360.engine.observe import observe
    # the fake answers every query on the table with the same rows: the count query reads cnt and earliest from the first row,
    # the per-date query reads bd and cnt from each. 37 rows rewritten today: 25 belong to 12 December, 12 to 2 December.
    sources.source.tables["INT_BBH_OPEN_TRADE_STAR"] = [{"cnt": 25, "earliest": datetime(2026, 12, 2), "bd": datetime(2026, 12, 12)}, {"cnt": 12, "bd": datetime(2026, 12, 2)}]
    res = observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 9, 0))
    later = [c for c in res["corrections"] if c["kind"] == "restated"]
    earlier = sorted((c for c in res["corrections"] if c["kind"] == "restated_by"), key=lambda c: c["business_date"])
    assert len(later) == 1 and later[0]["business_date"] == BD and later[0]["file_name"] == "INT_BBH_OPEN_TRADE_STAR" and later[0]["after_rows"] == 25
    assert later[0]["detail"].startswith("INT_BBH_OPEN_TRADE_STAR: this date's load changed 25 rows that belong to earlier business dates (back to 2026-12-02), by UPD_DATE against EFFECTIVE_DATE")
    assert [(c["business_date"], c["after_rows"]) for c in earlier] == [("2026-12-02", 12), ("2026-12-12", 25)]
    assert earlier[1]["detail"].startswith(f"INT_BBH_OPEN_TRADE_STAR: 25 rows of this business date were rewritten by the {BD} load")
    sql, binds = next((q, b) for q, b in sources.source.calls if "INT_BBH_OPEN_TRADE_STAR" in q and "GROUP BY" in q)
    assert "TRUNC(UPD_DATE) = TO_DATE(:bd" in sql and "TRUNC(EFFECTIVE_DATE) < TO_DATE(:bd" in sql and binds["bd"] == BD
    # observing again with the same counts adds nothing; the old date keeps its tag in the API and the history
    assert [c for c in observe(sources, [BD], client.app.state.settings, now=datetime(2026, 12, 18, 9, 5))["corrections"] if c["kind"].startswith("restated")] == []
    old = client.get("/integration360/corrections", params={"days": 400, "dag_id": "swp_transactions_processing", "date": "2026-12-12"}).json()["corrections"]
    assert len(old) == 1 and old[0]["kind"] == "restated_by" and old[0]["after_rows"] == 25
    h = client.get("/integration360/history", params={"days": 31}).json()["dags"].get("swp_transactions_processing") or []
    row = next((r for r in h if r["business_date"] == "2026-12-12"), None)
    assert row is None or "restated_by" in row["correction_kinds"]


def test_the_validator_accepts_the_restatement_spec():
    from integration360.rules import validate
    from integration360.config import settings
    assert all("restatement" not in p for p in validate(settings()))


def test_a_bitemporal_table_counts_the_versions_a_load_closed(client, sources, observed, monkeypatch):
    from integration360.engine.corrections import detect_restatements
    from datetime import datetime
    s = client.app.state.settings
    import dataclasses
    p = dataclasses.replace(s.pipeline("swp_transactions_processing"), restatements=("int_bbh_open_trade_star@SYS_FROM/VALID_FROM/SYS_TO",))
    # the fake answers every query on the table with the same rows: cnt serves the count, the closed-versions count and the per-date rows
    sources.source.tables["INT_BBH_OPEN_TRADE_STAR"] = [{"cnt": 9, "earliest": datetime(2026, 12, 10), "bd": datetime(2026, 12, 10)}]
    rows = detect_restatements(BD, p, sources.intermediate, sources.target, datetime(2026, 12, 18, 9, 0), registry=[])
    later = next(c for c in rows if c["kind"] == "restated")
    assert "9 earlier versions closed by SYS_TO and kept" in later["detail"] and "by SYS_FROM against VALID_FROM" in later["detail"]
    sql, binds = next((q, b) for q, b in sources.source.calls if "TRUNC(SYS_TO) = TO_DATE(:bd" in q)
    assert "TRUNC(VALID_FROM) < TO_DATE(:bd" in sql and binds["bd"] == BD
    from integration360.rules import validate
    assert all("restatement" not in x for x in validate(s))
