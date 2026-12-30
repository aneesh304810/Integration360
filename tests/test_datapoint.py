"""Data point time travel: the versions of one record from the RAW deliveries and the change feed, the stage 2 row now,
the gate, and the audit that keeps the lookup but never the value."""
from datetime import datetime

from conftest import BD

ORIG = {"ACCOUNT_NUMBER": "ACCT-2048", "TAXLOT_PORTFOLIO_ID": 2048, "INSTRUMENT_ID": 7711, "TRD_INSTRUMENT_ID": 7711, "QUANTITY_HELD": "1000",
        "SETTLED_QTY": "1000", "ASSET_PRICE": "242.31", "MARKET_VALUE_IN_ASSET_CURRENCY": "242310.00", "VALUATION_CLEAN_MARKET_VALUE": "242310.00",
        "TRADED_BOOK_COST_LOCAL": "180000", "TRADED_BOOK_COST_BASE": "180000", "VALUATION_COST": "180000", "VALUATION_ACCRUED_INTEREST": "0",
        "ASSET_CURRENCY": "USD", "AS_OF_DATE": datetime(2026, 12, 16), "BUSINESS_DATE": datetime(2026, 12, 16), "FILE_REGISTRY_ID": 401, "FILE_ROW_NUMBER": 18221}
CHANGE = {**ORIG, "QUANTITY_HELD": "100", "SETTLED_QTY": "100", "MARKET_VALUE_IN_ASSET_CURRENCY": "24231.00", "VALUATION_CLEAN_MARKET_VALUE": "24231.00",
          "BUSINESS_DATE": datetime(2026, 12, 19), "FILE_REGISTRY_ID": 455, "FILE_ROW_NUMBER": 3}
RESEND = {**CHANGE, "BUSINESS_DATE": datetime(2026, 12, 20), "FILE_REGISTRY_ID": 470, "FILE_ROW_NUMBER": 9}
REG = [
    {"FILE_REGISTRY_ID": 401, "FILE_NAME": "EOD_POSITIONS", "SRC_FILE_NAME": "GWP_Out_EodPositions_20261216.out", "BUSINESS_DATE": datetime(2026, 12, 16),
     "STATUS": "ARCHIVED", "LOAD_END_TS": datetime(2026, 12, 17, 2, 14), "ARCHIVE_TS": datetime(2026, 12, 17, 2, 15), "RETRY_COUNT": 0},
    {"FILE_REGISTRY_ID": 455, "FILE_NAME": "EODCHANGEDPOSITIONS", "SRC_FILE_NAME": "GWP_Out_EodChangedPositions_20261219.out", "BUSINESS_DATE": datetime(2026, 12, 19),
     "STATUS": "ARCHIVED", "LOAD_END_TS": datetime(2026, 12, 20, 2, 20), "ARCHIVE_TS": datetime(2026, 12, 20, 2, 21), "RETRY_COUNT": 0},
    {"FILE_REGISTRY_ID": 470, "FILE_NAME": "EODCHANGEDPOSITIONS", "SRC_FILE_NAME": "GWP_Out_EodChangedPositions_20261220.out", "BUSINESS_DATE": datetime(2026, 12, 20),
     "STATUS": "ARCHIVED", "LOAD_END_TS": datetime(2026, 12, 21, 2, 18), "ARCHIVE_TS": datetime(2026, 12, 21, 2, 19), "RETRY_COUNT": 0},
]
NOW = {"QUANTITY_HELD": 100, "SETTLED_QTY": 100, "ASSET_PRICE": 242.31, "MARKET_VALUE_IN_ASSET_CURRENCY": 24231.0, "VALUATION_CLEAN_MARKET_VALUE": 24231.0,
       "TRADED_BOOK_COST_LOCAL": 180000, "TRADED_BOOK_COST_BASE": 180000, "VALUATION_COST": 180000, "VALUATION_ACCRUED_INTEREST": 0,
       "ASSET_CURRENCY": "USD", "AS_OF_DATE": datetime(2026, 12, 16), "BUSINESS_DATE": datetime(2026, 12, 16),
       "ACCOUNT_NUMBER": "ACCT-2048", "TAXLOT_PORTFOLIO_ID": 2048, "INSTRUMENT_ID": 7711, "TRD_INSTRUMENT_ID": 7711}


def _reader(env, with_change=True):
    from integration360.adapters import FakeSource
    from integration360.adapters.datapoint_reader import DatapointReader
    from integration360.config import settings
    s = settings()
    tables = {"RAW_EOD_POSITIONS": [ORIG], "RAW_EOD_CHANGED_POSITION": [CHANGE, RESEND] if with_change else [], "FILE_REGISTRY": REG, "INT_EOD_POSITIONS": [NOW]}
    fake = FakeSource(tables)
    return DatapointReader(fake, fake, "", "", "", s.datasets, restricted=s.restricted_columns), fake


def test_describe_names_the_as_of_and_changed_at_columns(env):
    rdr, _ = _reader(env)
    pos = next(x for x in rdr.describe() if x["id"] == "positions")
    assert pos["as_of"] == "AS_OF_DATE" and pos["changed_at"] == "POSITION_CHANGED_AS_OF_DATE"
    assert next(x for x in rdr.describe() if x["id"] == "transactions")["as_of"] is None


def test_the_datasets_file_is_read_and_restricted_columns_never_come_back(env):
    from integration360.config import settings
    s = settings()
    ids = [d.id for d in s.datasets]
    assert ids == ["positions", "transactions", "transaction_details", "taxlots"]
    pos = s.datasets[0]
    txn, det, lots = s.datasets[1], s.datasets[2], s.datasets[3]
    assert txn.adjustment == {"type": "ADJUSTMENT_TYPE", "old": "ADJ_OLD_VALUE", "new": "ADJ_NEW_VALUE"} and "ADJ_NEW_VALUE" in txn.columns
    assert det.key == ["TRANSACTION_ID", "TRANSACTION_DETAIL_ID"] and [v.table for v in det.versions] == ["RAW_TRANSACTION_DETAIL", "RAW_TRANSACTION_DETAIL_UPD"]
    assert lots.key == ["TAXLOT_ID"] and lots.now_table == "INT_TAXLOT" and [v.kind for v in lots.versions] == ["delivery"] and not lots.adjustment
    assert "PAYMENT_DETAILS" in s.restricted_columns and "BENEFICIARY" in s.restricted_columns
    assert pos.key == ["TAXLOT_PORTFOLIO_ID", "TRD_INSTRUMENT_ID"] and pos.search == ["ACCOUNT_NUMBER", "INSTRUMENT_ID"]
    assert pos.now_table == "INT_EOD_POSITIONS" and [v.kind for v in pos.versions] == ["delivery", "change"]
    assert "NAME" in s.restricted_columns and "TAX_ID" in s.restricted_columns


def test_versions_are_the_original_delivery_then_each_change_feed_row_with_what_changed(env):
    rdr, fake = _reader(env)
    d = rdr.dataset("positions")
    out = rdr.versions(d, {"TAXLOT_PORTFOLIO_ID": "2048", "TRD_INSTRUMENT_ID": "7711"}, BD)
    v = out["versions"]
    assert [x["kind"] for x in v] == ["original", "correction", "change feed, no difference"]
    assert v[0]["known_at"] == "2026-12-17T02:14:00" and v[0]["file"] == {"registry_id": 401, "name": "GWP_Out_EodPositions_20261216.out", "status": "ARCHIVED", "row": 18221, "retry": 0}
    assert v[0]["values"]["QUANTITY_HELD"] == 1000 and v[1]["values"]["QUANTITY_HELD"] == 100
    # the correction names the columns that moved, from and to; the re-send four days later moved nothing
    moved = {c["column"]: (c["from"], c["to"]) for c in v[1]["changes"]}
    assert moved["QUANTITY_HELD"] == (1000, 100) and moved["MARKET_VALUE_IN_ASSET_CURRENCY"] == (242310.0, 24231.0) and "ASSET_PRICE" not in moved
    assert v[1]["row_business_date"] == "2026-12-19" and v[1]["feed"] == "EODCHANGEDPOSITIONS" and v[2]["changes"] == []
    assert v[0]["late"] is False and v[0]["backfill"] is False
    # now: the stage 2 row, read live, agreeing with the latest version
    assert out["now"]["table"] == "INT_EOD_POSITIONS" and out["now"]["values"]["QUANTITY_HELD"] == 100 and out["now"]["differs_from_latest"] is False
    assert out["now"]["context"]["ASSET_CURRENCY"] == "USD"
    # the delivery table is read on the date; the change feed from the date on; the registry once for the files behind the rows
    sqls = [q for q, _ in fake.calls]
    assert any("RAW_EOD_POSITIONS" in q and ") = TO_DATE(:bd" in q for q in sqls)
    # a position key recurs every day, so a change row is a version of this date only when it is a position AS OF this date
    assert any("RAW_EOD_CHANGED_POSITION" in q and "REGEXP_REPLACE(TO_CHAR(AS_OF_DATE)" in q and "= :bd8" in q and "TO_DATE(:bd" not in q for q in sqls)
    assert any(b.get("bd8") == "20261216" for _, b in fake.calls)
    assert sum("FROM FILE_REGISTRY " in q for q in sqls) == 1
    # a key is compared as text, so a NUMBER column and a VARCHAR column take the same path; the key values are bound, never inlined
    assert all("2048" not in q for q in sqls) and any(b.get("k_taxlot_portfolio_id") == "2048" for _, b in fake.calls)
    assert all(s["ok"] for s in out["sources"]) and {s["kind"] for s in out["sources"]} == {"delivery", "change", "now"}


def test_a_delivery_loaded_after_the_next_noon_is_late_and_a_change_table_that_fails_is_named_not_fatal(env):
    from integration360.adapters import FakeSource
    from integration360.adapters.datapoint_reader import DatapointReader
    from integration360.config import settings
    s = settings()
    late_reg = [{**REG[0], "LOAD_END_TS": datetime(2026, 12, 17, 14, 40)}]

    class Flaky(FakeSource):
        def query(self, sql, binds=None):
            if "RAW_EOD_CHANGED_POSITION" in sql.upper():
                raise RuntimeError("ORA-00942: table or view does not exist")
            return super().query(sql, binds)
    fake = Flaky({"RAW_EOD_POSITIONS": [ORIG], "FILE_REGISTRY": late_reg, "INT_EOD_POSITIONS": [NOW]})
    rdr = DatapointReader(fake, fake, "", "", "", s.datasets)
    out = rdr.versions(rdr.dataset("positions"), {"TAXLOT_PORTFOLIO_ID": 2048, "TRD_INSTRUMENT_ID": 7711}, BD)
    assert [x["kind"] for x in out["versions"]] == ["original"] and out["versions"][0]["late"] is True
    bad = next(s for s in out["sources"] if not s["ok"])
    assert bad["table"] == "RAW_EOD_CHANGED_POSITION" and "ORA-00942" in bad["reason"]
    # the stage 2 row differs from the only version the files explain: something else wrote it
    assert out["now"]["differs_from_latest"] is True


def test_search_returns_keys_only_and_needs_a_term(env):
    import pytest
    from integration360.adapters.datapoint_reader import DatapointError
    rdr, fake = _reader(env)
    d = rdr.dataset("positions")
    rows = rdr.search(d, {"ACCOUNT_NUMBER": "acct-2048", "QUANTITY_HELD": "1000"}, BD)
    assert rows == [{"TAXLOT_PORTFOLIO_ID": 2048, "TRD_INSTRUMENT_ID": 7711, "ACCOUNT_NUMBER": "ACCT-2048", "INSTRUMENT_ID": 7711, "business_date": BD}]
    q, b = fake.calls[-1]
    assert "QUANTITY_HELD" not in q and b["s_account_number"] == "ACCT-2048" and "INT_EOD_POSITIONS" in q
    with pytest.raises(DatapointError):
        rdr.search(d, {"QUANTITY_HELD": "1000"}, BD)


def test_the_routes_are_gated_and_every_lookup_is_written_down_without_the_value(client, env, monkeypatch):
    from integration360.store import repo
    rdr, fake = _reader(env)
    client.app.state.sources.datapoint = rdr
    monkeypatch.setenv("I360_ADMIN_TOKEN", "t0k")
    key = {"dataset": "positions", "business_date": BD, "TAXLOT_PORTFOLIO_ID": "2048", "TRD_INSTRUMENT_ID": "7711"}
    # the datasets route carries no value, so it is open
    ds = client.get("/integration360/datapoint/datasets").json()
    assert ds["available"] is True and [d["id"] for d in ds["datasets"]] == ["positions", "transactions", "transaction_details", "taxlots"] and ds["gate"] == "admin token"
    # standalone: no token, no values, and the refusal is on record
    assert client.get("/integration360/datapoint/versions", params=key).status_code == 403
    assert client.get("/integration360/datapoint/search", params={"dataset": "positions", "ACCOUNT_NUMBER": "ACCT-2048"}).status_code == 403
    # nothing to search for is a plain 400, before the gate and without an audit line
    r = client.get("/integration360/datapoint/search", params={"dataset": "positions", "business_date": BD})
    assert r.status_code == 400 and "ACCOUNT_NUMBER" in r.json()["detail"]
    r = client.get("/integration360/datapoint/versions", params=key, headers={"Authorization": "Bearer t0k"})
    assert r.status_code == 200 and [v["kind"] for v in r.json()["versions"]] == ["original", "correction", "change feed, no difference"] and r.json()["tz"]
    rows = repo.lookups(1)
    assert sorted(x["decision"] for x in rows) == ["allowed", "denied", "denied"]
    ok = next(x for x in rows if x["decision"] == "allowed")
    assert ok["user_id"] == "admin-token" and ok["dataset"] == "positions" and ok["business_key"] == "TAXLOT_PORTFOLIO_ID=2048;TRD_INSTRUMENT_ID=7711"
    assert ok["result_count"] == 3 and "RAW_EOD_POSITIONS" in ok["tables"]
    assert "1000" not in str(ok) and "100" not in (ok["business_key"] + ok["tables"])   # the value is never in the audit
    # a host application supplies its own gate: the user it returns is the one on record
    client.app.state.value_guard = lambda request: {"user_id": "aneesh"}
    assert client.get("/integration360/datapoint/datasets").json()["gate"] == "host permission"
    assert client.get("/integration360/datapoint/versions", params=key).status_code == 200
    assert {x["user_id"] for x in repo.lookups(1)} == {"anonymous", "admin-token", "aneesh"}
    assert any(x["user_id"] == "aneesh" for x in client.get("/integration360/datapoint/lookups").json()["lookups"])
    del client.app.state.value_guard


def test_an_unknown_dataset_and_a_missing_key_column_answer_plainly(client, env, monkeypatch):
    rdr, _ = _reader(env)
    client.app.state.sources.datapoint = rdr
    monkeypatch.setenv("I360_ADMIN_TOKEN", "t0k")
    h = {"Authorization": "Bearer t0k"}
    assert client.get("/integration360/datapoint/versions", params={"dataset": "cash", "business_date": BD}, headers=h).status_code == 404
    r = client.get("/integration360/datapoint/versions", params={"dataset": "positions", "business_date": BD, "TAXLOT_PORTFOLIO_ID": "2048"}, headers=h)
    assert r.status_code == 502 and "TRD_INSTRUMENT_ID" in r.json()["detail"]


def test_a_change_file_that_states_its_own_adjustment_is_a_correction_even_when_no_listed_measure_moved(env):
    """Transaction update files carry ADJUSTMENT_TYPE / ADJ_OLD_VALUE / ADJ_NEW_VALUE: the file's own word on what it corrected."""
    from integration360.adapters import FakeSource
    from integration360.adapters.datapoint_reader import DatapointReader
    from integration360.config import settings
    s = settings()
    base = {"TRANSACTION_ID": 9001, "ACCOUNT_ID": 55, "INSTRUMENT_ID": 7711, "QUANTITY": "500", "PRICE": "10", "UNIT_PRICE": "10", "NET_TRANSACTION_AMOUNT": "5000",
            "BASE_TRANSACTION_AMOUNT": "5000", "COST": "5000", "BASE_COST": "5000", "ORIGINAL_COST_LOCAL": "5000", "ORIGINAL_COST_BASE": "5000",
            "CURRENT_FACE_AMT": "0", "NET_ACCRUED_INTEREST_AMT": "0", "NET_TAXES_AMT": "0", "TRADE_DATE": "20261216", "SETTLEMENT_DATE": "20261218",
            "TRANSACTION_DATE": "20261216", "TRANSACTION_TYPE": "BUY", "ADJUSTMENT_TYPE": None, "ADJ_OLD_VALUE": None, "ADJ_NEW_VALUE": None,
            "BUSINESS_DATE": datetime(2026, 12, 16), "FILE_REGISTRY_ID": 601, "FILE_ROW_NUMBER": 7}
    upd = {**base, "SETTLEMENT_DATE": "20261219", "ADJUSTMENT_TYPE": "SETTLEMENT_DATE", "ADJ_OLD_VALUE": "20261218", "ADJ_NEW_VALUE": "20261219",
           "BUSINESS_DATE": datetime(2026, 12, 17), "FILE_REGISTRY_ID": 640, "FILE_ROW_NUMBER": 2}
    reg = [{"FILE_REGISTRY_ID": 601, "FILE_NAME": "TRANSACTIONHEADER", "SRC_FILE_NAME": "th_20261216.out", "BUSINESS_DATE": datetime(2026, 12, 16),
            "STATUS": "ARCHIVED", "LOAD_END_TS": datetime(2026, 12, 17, 2, 0), "ARCHIVE_TS": None, "RETRY_COUNT": 0},
           {"FILE_REGISTRY_ID": 640, "FILE_NAME": "TRANSACTIONHEADERUPD", "SRC_FILE_NAME": "thu_20261217.out", "BUSINESS_DATE": datetime(2026, 12, 17),
            "STATUS": "ARCHIVED", "LOAD_END_TS": datetime(2026, 12, 18, 2, 0), "ARCHIVE_TS": None, "RETRY_COUNT": 0}]
    fake = FakeSource({"RAW_TRANSACTION_HEADER": [base], "RAW_TRANSACTION_HEADER_UPD": [upd], "FILE_REGISTRY": reg, "INT_TRANSACTION_HEADER": [upd]})
    rdr = DatapointReader(fake, fake, "", "", "", s.datasets, restricted=s.restricted_columns)
    r = rdr.versions(rdr.dataset("transactions"), {"TRANSACTION_ID": "9001"}, "2026-12-16")
    v1, v2 = r["versions"]
    assert v1["adjustment"] is None and v1["kind"] == "original"
    assert v2["kind"] == "correction" and v2["changes"] == []   # no measure moved; the file itself says what changed
    assert v2["adjustment"] == {"type": "SETTLEMENT_DATE", "from": "20261218", "to": "20261219", "differs": True}
    assert v2["context"]["SETTLEMENT_DATE"] == "20261219"
    # the adjustment columns were selected from both tables, and nothing restricted was
    sqls = [q for q, _ in fake.calls if "RAW_TRANSACTION_HEADER" in q]
    assert all("ADJ_NEW_VALUE" in q and "NARRATIVE" not in q and "BENEFICIARY" not in q for q in sqls)


OTHER_DAY = {**CHANGE, "QUANTITY_HELD": "-452379.49", "SETTLED_QTY": "-452379.49", "AS_OF_DATE": "20261123", "POSITION_CHANGED_AS_OF_DATE": "20261203",
             "BUSINESS_DATE": datetime(2026, 12, 4), "FILE_REGISTRY_ID": 816, "FILE_ROW_NUMBER": 34}


def test_a_change_row_that_is_a_position_of_another_day_is_not_a_version_of_this_date(env):
    """The laptop case: the change feed re-sends the key with AS_OF_DATE 23 Nov in a file of 4 Dec. It is not a correction of the
    4 Nov position and must not be shown as one. The SQL asks by as-of date; a source that answers with every row is filtered too."""
    from integration360.adapters import FakeSource
    from integration360.adapters.datapoint_reader import DatapointReader
    from integration360.config import settings
    s = settings()
    reg = REG + [{"FILE_REGISTRY_ID": 816, "FILE_NAME": "EODCHANGEDPOSITIONS", "SRC_FILE_NAME": "GWP_Out_EodChangedPositions_20261204.out", "BUSINESS_DATE": datetime(2026, 12, 4),
                  "STATUS": "ARCHIVED", "LOAD_END_TS": datetime(2026, 12, 17, 21, 0), "ARCHIVE_TS": datetime(2026, 12, 17, 21, 1), "RETRY_COUNT": 0}]
    fake = FakeSource({"RAW_EOD_POSITIONS": [ORIG], "RAW_EOD_CHANGED_POSITION": [CHANGE, RESEND, OTHER_DAY], "FILE_REGISTRY": reg, "INT_EOD_POSITIONS": [NOW]})
    rdr = DatapointReader(fake, fake, "", "", "", s.datasets)
    d = rdr.dataset("positions")
    assert d.as_of == "AS_OF_DATE" and d.changed_at == "POSITION_CHANGED_AS_OF_DATE"
    out = rdr.versions(d, {"TAXLOT_PORTFOLIO_ID": "2048", "TRD_INSTRUMENT_ID": "7711"}, BD)
    assert [x["kind"] for x in out["versions"]] == ["original", "correction", "change feed, no difference"] and out["as_of"] == "AS_OF_DATE"
    assert all(x["as_of"] in (None, BD) for x in out["versions"]) and out["versions"][1]["changed_on"] is None
    # the change-only column is read from the change table and never asked of the delivery table
    sqls = [q for q, _ in fake.calls]
    assert any("RAW_EOD_CHANGED_POSITION" in q and "POSITION_CHANGED_AS_OF_DATE" in q for q in sqls)
    assert not any("RAW_EOD_POSITIONS" in q and "POSITION_CHANGED_AS_OF_DATE" in q for q in sqls)


def test_history_lists_every_date_the_key_was_seen_with_corrections_and_now(env):
    """Across dates: the 16th delivered and corrected (two change rows, one moved a value); the 23rd known only from a change
    row of another file; stage 2 agrees on the 16th."""
    from integration360.adapters import FakeSource
    from integration360.adapters.datapoint_reader import DatapointReader
    from integration360.config import settings
    s = settings()
    reg = REG + [{"FILE_REGISTRY_ID": 816, "FILE_NAME": "EODCHANGEDPOSITIONS", "SRC_FILE_NAME": "GWP_Out_EodChangedPositions_20261204.out", "BUSINESS_DATE": datetime(2026, 12, 4),
                  "STATUS": "ARCHIVED", "LOAD_END_TS": datetime(2026, 12, 17, 21, 0), "ARCHIVE_TS": datetime(2026, 12, 17, 21, 1), "RETRY_COUNT": 0}]
    fake = FakeSource({"RAW_EOD_POSITIONS": [ORIG], "RAW_EOD_CHANGED_POSITION": [CHANGE, RESEND, OTHER_DAY], "FILE_REGISTRY": reg, "INT_EOD_POSITIONS": [NOW]})
    rdr = DatapointReader(fake, fake, "", "", "", s.datasets)
    h = rdr.history(rdr.dataset("positions"), {"TAXLOT_PORTFOLIO_ID": "2048", "TRD_INSTRUMENT_ID": "7711"})
    dates = {x["business_date"]: x for x in h["dates"]}
    assert [x["business_date"] for x in h["dates"]] == [BD, "2026-11-23"]
    d16 = dates[BD]
    assert d16["delivered"] and d16["versions"] == 3 and d16["changes"] == 2 and d16["corrections"] == 1
    assert d16["original"]["QUANTITY_HELD"] == 1000 and d16["latest"]["QUANTITY_HELD"] == 100 and d16["now"]["QUANTITY_HELD"] == 100 and d16["now_differs"] is False
    assert d16["latest_known_at"] == "2026-12-21T02:18:00" and d16["files"][0] == "GWP_Out_EodPositions_20261216.out"
    d23 = dates["2026-11-23"]
    assert d23["delivered"] is False and d23["versions"] == 1 and d23["corrections"] == 0 and d23["latest"]["QUANTITY_HELD"] == -452379.49 and d23["now"] is None
    assert h["summary"] == {"dates": 2, "corrected": 1, "now_differs": 0, "first": "2026-11-23", "last": BD} and h["measures"][0] == "QUANTITY_HELD"
    # the search across dates groups by key and says when the key was first and last seen
    rows = rdr.search(rdr.dataset("positions"), {"ACCOUNT_NUMBER": "ACCT-2048"}, None)
    q, _ = fake.calls[-1]
    assert "GROUP BY" in q and "MAX(BUSINESS_DATE) AS LAST_SEEN" in q and "COUNT(DISTINCT TRUNC(BUSINESS_DATE)) AS DATES_SEEN" in q
    assert rows[0]["TAXLOT_PORTFOLIO_ID"] == 2048 and "first_seen" in rows[0]


def test_changed_on_a_date_lists_the_records_a_change_file_moved_against_what_the_hub_held_before(env):
    """The files of the 19th: one change row for the key; against the 16th's delivery it moved three columns. Re-sends that
    move nothing are counted, not listed."""
    from integration360.adapters import FakeSource
    from integration360.adapters.datapoint_reader import DatapointReader
    from integration360.config import settings
    s = settings()
    fake = FakeSource({"RAW_EOD_POSITIONS": [ORIG], "RAW_EOD_CHANGED_POSITION": [CHANGE, RESEND], "FILE_REGISTRY": REG, "INT_EOD_POSITIONS": [NOW]})
    rdr = DatapointReader(fake, fake, "", "", "", s.datasets)
    d = rdr.dataset("positions")
    out = rdr.changed(d, "2026-12-19")
    assert out["scope"] == "delivered" and out["counts"]["read"] == 1 and out["counts"]["changed"] == 1 and out["counts"]["unchanged"] == 0
    r = out["rows"][0]
    assert r["key"] == {"TAXLOT_PORTFOLIO_ID": "2048", "TRD_INSTRUMENT_ID": "7711"} and r["record_date"] == BD and r["file_date"] == "2026-12-19"
    assert [c["column"] for c in r["changes"]] == ["QUANTITY_HELD", "SETTLED_QTY", "MARKET_VALUE_IN_ASSET_CURRENCY", "VALUATION_CLEAN_MARKET_VALUE"] and r["changes"][0] == {"column": "QUANTITY_HELD", "from": 1000, "to": 100}
    assert r["file"]["name"] == "GWP_Out_EodChangedPositions_20261219.out" and r["prior"] == {"kind": "delivery", "file_date": BD} and r["known_at"] == "2026-12-20T02:20:00"
    # the 20th re-sends the same values: nothing listed, one counted as unchanged, the prior being the 19th's change row
    out2 = rdr.changed(d, "2026-12-20")
    assert out2["counts"] == {"read": 1, "changed": 0, "unchanged": 1, "records": 1, "truncated": False}
    # the records OF the 16th that any later file corrected
    out3 = rdr.changed(d, BD, scope="record")
    assert out3["scope"] == "record" and out3["counts"]["changed"] == 1 and out3["rows"][0]["record_date"] == BD
    # the prior lookup binds the keys, never inlines them
    assert all("2048" not in q for q, _ in fake.calls)


def test_history_and_changed_routes_are_gated_and_written_down(client, env, monkeypatch):
    from integration360.adapters import FakeSource
    from integration360.adapters.datapoint_reader import DatapointReader
    from integration360.config import settings
    from integration360.store import repo
    s = settings()
    fake = FakeSource({"RAW_EOD_POSITIONS": [ORIG], "RAW_EOD_CHANGED_POSITION": [CHANGE, RESEND], "FILE_REGISTRY": REG, "INT_EOD_POSITIONS": [NOW]})
    client.app.state.sources.datapoint = DatapointReader(fake, fake, "", "", "", s.datasets)
    monkeypatch.setenv("I360_ADMIN_TOKEN", "t0k")
    s.admin_token = "t0k"
    k = "TAXLOT_PORTFOLIO_ID=2048&TRD_INSTRUMENT_ID=7711"
    assert client.get(f"/integration360/datapoint/history?dataset=positions&{k}").status_code == 403
    r = client.get(f"/integration360/datapoint/history?dataset=positions&{k}", headers={"Authorization": "Bearer t0k"})
    assert r.status_code == 200 and r.json()["dates"][0]["business_date"] == BD and r.json()["tz"]
    r = client.get("/integration360/datapoint/changed?dataset=positions&business_date=2026-12-19", headers={"Authorization": "Bearer t0k"})
    assert r.status_code == 200 and r.json()["counts"]["changed"] == 1
    kinds = [(x["business_key"], x["decision"]) for x in repo.lookups(1)]
    assert ("TAXLOT_PORTFOLIO_ID=2048;TRD_INSTRUMENT_ID=7711", "denied") in kinds and ("changed:delivered", "allowed") in kinds
