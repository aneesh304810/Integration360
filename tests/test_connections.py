"""Four connections, kept apart: store, control (RAW), staging and target. No SQL joins two of them."""
from datetime import date

from integration360.adapters import Sources, FakeSource, TargetReader
from integration360.adapters.hub_reader import HubReader
from integration360.config import Settings, reset_settings, settings


class Recording:
    """A stand-in connection that records every SQL it is asked and answers from a table-name map."""
    available = True
    reason = ""

    def __init__(self, answers=None):
        self.sql, self.answers = [], answers or {}

    def query(self, sql, binds=None):
        self.sql.append((sql, dict(binds or {})))
        for key, rows in self.answers.items():
            if key in sql:
                return rows(binds) if callable(rows) else rows
        return []


def test_bad_rows_join_happens_in_memory_when_staging_is_another_database():
    stg = Recording({"FILE_REGISTRY_ID AS file_registry_id": [{"file_registry_id": 7, "file_row_number": 12, "reason": "MISSING_ACCOUNT_BASE_CURRENCY"},
                                                               {"file_registry_id": 7, "file_row_number": 40, "reason": "MISSING_ACCOUNT_BASE_CURRENCY"}],
                     "COUNT(*) AS bad_rows": [{"bad_rows": 2}]})
    ctl = Recording({"FILE_ROW_NUMBER IN": [{"file_row_number": 12, "account_base_currency": None}, {"file_row_number": 40, "account_base_currency": ""}],
                     "COUNT(*) AS total_rows": [{"total_rows": 500}]})
    h = HubReader(ctl, "CTL_OWNER", "STG_OWNER", "CTL_OWNER", staging_source=stg)
    assert not h.same_connection
    out = h.bad_rows("stg_account", "raw_accounts", "2026-12-01", ["ACCOUNT_BASE_CURRENCY"])
    assert out["joined"] == "in memory" and out["total_rows"] == 500 and out["bad_rows"] == 2
    assert [r["file_row_number"] for r in out["rows"]] == [12, 40]
    assert all("account_base_currency" in r and r["reason"].startswith("MISSING_") for r in out["rows"])
    # staging SQL never names the RAW table, control SQL never names the staging model
    assert all("RAW_ACCOUNTS" not in q and "STG_OWNER.STG_ACCOUNT" in q for q, _ in stg.sql)
    assert all("STG_ACCOUNT" not in q and "CTL_OWNER.RAW_ACCOUNTS" in q for q, _ in ctl.sql)
    assert all("JOIN" not in q.upper() for q, _ in stg.sql + ctl.sql)
    # the keys are bound, not interpolated
    sql, binds = ctl.sql[0]
    assert binds == {"reg": 7, "n0": 12, "n1": 40} and ":n0" in sql and ":n1" in sql


def test_bad_rows_join_stays_in_sql_on_one_connection():
    one = Recording()
    h = HubReader(one, "CTL_OWNER", "STG_OWNER", "CTL_OWNER")
    assert h.same_connection
    h.bad_rows("stg_account", "raw_accounts", "2026-12-01", ["ACCOUNT_BASE_CURRENCY"])
    assert any("JOIN" in q for q, _ in one.sql)


def test_held_reads_the_staging_connection_only():
    stg, ctl = Recording(), Recording()
    HubReader(ctl, "CTL", "STG", "CTL", staging_source=stg).held("stg_taxlot", "2026-12-01")
    assert stg.sql and not ctl.sql and all("STG.STG_TAXLOT" in q for q, _ in stg.sql)


def test_target_reader_counts_marts_per_date_and_never_selects_values():
    tgt = Recording({"COUNT(*) AS cnt": lambda b: [{"cnt": 32503}]})
    rdr = TargetReader(tgt, "MART_OWNER", "BUSINESS_DATE")       # equals mode: a date-partitioned table
    out = rdr.counts(["position", "OTHER_OWNER.open_trade"], "2026-12-01")
    assert out == [{"table": "POSITION", "rows": 32503}, {"table": "OTHER_OWNER.OPEN_TRADE", "rows": 32503}]
    assert "MART_OWNER.POSITION" in tgt.sql[0][0] and "OTHER_OWNER.OPEN_TRADE" in tgt.sql[1][0]
    assert all(q.strip().upper().startswith("SELECT COUNT(*)") for q, _ in tgt.sql)
    assert all("TRUNC(BUSINESS_DATE) = TO_DATE" in q for q, _ in tgt.sql)
    assert rdr.counts(["bad name;"], "2026-12-01")[0]["error"] == "bad identifier"
    off = TargetReader(None)
    assert not off.available and "I360_TARGET_DSN" in off.reason


def test_target_current_state_tables_count_rows_updated_since_the_date_by_the_loading_user():
    """Stage 3 has no business date: UPD_DATE and UPD_USER. Landed = rows updated on or after the date by the loader; total beside it."""
    def answer(binds):
        return [{"cnt": 41 if "writer" in binds else 900}]
    tgt = Recording({"COUNT(*) AS cnt FROM MART_OWNER.SWP_ENTITY_VW WHERE": answer, "COUNT(*) AS cnt FROM MART_OWNER.SWP_ENTITY_VW": [{"cnt": 900}]})
    rdr = TargetReader(tgt, "MART_OWNER", "UPD_DATE", mode="on_or_after", writer_column="UPD_USER", writer="LOADER_USER")
    out = rdr.counts(["swp_entity_vw"], "2026-12-15")
    assert out == [{"table": "SWP_ENTITY_VW", "rows": 41, "total": 900}]
    q, binds = tgt.sql[0]
    assert "TRUNC(UPD_DATE) >= TO_DATE(:bd" in q and "UPD_USER = :writer" in q and binds == {"bd": "2026-12-15", "writer": "LOADER_USER"}
    assert tgt.sql[1][1] == {} and "WHERE" not in tgt.sql[1][0]
    # no writer configured: the date filter alone
    rdr2 = TargetReader(tgt, "MART_OWNER", "UPD_DATE", mode="on_or_after", writer_column="UPD_USER", writer="")
    rdr2.counts(["swp_entity_vw"], "2026-12-15")
    assert "UPD_USER" not in tgt.sql[2][0]
    # the rules file drives the two layers differently
    reset_settings()
    src = Sources(Recording(), settings(), staging=Recording(), target=Recording())
    assert src.target.mode == "on_or_after" and src.target.date_column == "UPD_DATE" and src.target.writer_column == "UPD_USER"
    assert src.intermediate.mode == "equals" and src.intermediate.date_column == "BUSINESS_DATE"
    from integration360.engine.reconciler import reconcile
    from integration360.config import Pipeline
    p = Pipeline(id="x", dag_id="d", name="n", channel="file", interfaces=("ACCOUNTS",), marts=("SWP_ENTITY_VW",))
    row = reconcile({"pipeline": p, "registry": [{"file_name": "ACCOUNTS", "status": "ARCHIVED", "trailer_row_count": 41, "raw_row_count": 41}], "held": [], "marts": out})[0]
    assert row["landed"] == 41 and row["target_total"] == 900


def test_connection_settings_default_to_the_control_connection(monkeypatch):
    for k in ("I360_STAGING_DSN", "I360_STAGING_USER", "I360_STAGING_PASSWORD", "I360_TARGET_DSN"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("I360_ORACLE_DSN", "ctl:1521/svc"); monkeypatch.setenv("I360_ORACLE_USER", "reader"); monkeypatch.setenv("I360_ORACLE_PASSWORD", "x")
    s = Settings.from_env()
    assert (s.staging_dsn, s.staging_user, s.staging_password) == ("ctl:1521/svc", "reader", "x") and s.target_dsn == ""
    monkeypatch.setenv("I360_STAGING_DSN", "stg:1521/svc2"); monkeypatch.setenv("I360_TARGET_DSN", "tgt:1521/svc3"); monkeypatch.setenv("I360_TARGET_USER", "mart_reader")
    s = Settings.from_env()
    assert s.staging_dsn == "stg:1521/svc2" and s.staging_user == "reader" and s.target_dsn == "tgt:1521/svc3" and s.target_user == "mart_reader"


def test_sources_report_staging_and_target_connections():
    reset_settings()
    ctl, stg = FakeSource({}), FakeSource({})
    src = Sources(ctl, settings(), staging=stg, target=None)
    st = src.status()
    assert "its own staging connection" in st["hub_exceptions"]["via"]
    assert st["target"]["available"] is False and "I360_TARGET_DSN" in st["target"]["reason"]
    same = Sources(ctl, settings()).status()
    assert same["hub_exceptions"]["via"] == "the control connection"


def test_admin_lists_the_four_oracle_connections_and_marts_count_as_landed():
    from integration360.admin import CONNECTORS, check
    keys = [c["key"] for c in CONNECTORS]
    assert keys.index("store") < keys.index("oracle") < keys.index("staging") < keys.index("target")
    envs = {f["env"] for c in CONNECTORS for f in c["fields"]}
    assert {"I360_STAGING_DSN", "I360_STAGING_USER", "I360_STAGING_PASSWORD", "I360_TARGET_DSN", "I360_TARGET_USER", "I360_TARGET_PASSWORD", "I360_TARGET_SCHEMA"} <= envs
    reset_settings()
    assert check("target")["ok"] is None and check("staging")["ok"] is None
    from integration360.engine.reconciler import reconcile
    from integration360.config import Pipeline
    p = Pipeline(id="file-pos", dag_id="d", name="n", channel="file", interfaces=("EOD_POSITIONS",), staging=("stg_eod_positions",), marts=("POSITION",))
    ctx = {"pipeline": p, "registry": [{"file_name": "EOD_POSITIONS", "status": "ARCHIVED", "trailer_row_count": 100, "raw_row_count": 100}],
           "held": [{"model": "stg_eod_positions", "total_rows": 100, "held_rows": 3}], "marts": [{"table": "POSITION", "rows": 97}]}
    row = reconcile(ctx)[0]
    assert row["passed"] == 97 and row["landed"] == 97 and row["ok"] is True
    assert reconcile({"pipeline": p, "registry": ctx["registry"], "held": [], "marts": []})[0]["landed"] is None


def test_intermediate_tables_are_counted_over_the_staging_connection_as_merged():
    """Stage 2 holds INT_* tables with a BUSINESS_DATE and no DQ columns: one count per table and date, on the staging connection."""
    reset_settings()
    ctl = Recording()
    stg = Recording({"COUNT(*) AS cnt": [{"cnt": 337379}]})
    src = Sources(ctl, settings(), staging=stg)
    out = src.intermediate.counts(["int_taxlot"], "2026-11-03")
    assert out == [{"table": "INT_TAXLOT", "rows": 337379}]
    assert stg.sql and not ctl.sql and "INT_TAXLOT" in stg.sql[0][0] and "DQ_STATUS_CD" not in stg.sql[0][0]
    from integration360.engine.reconciler import reconcile
    from integration360.config import Pipeline
    p = Pipeline(id="file-taxlot", dag_id="d", name="n", channel="file", interfaces=("TAXLOTS",), staging=("stg_taxlot",), intermediate=("int_taxlot",), marts=("TAXLOT",))
    row = reconcile({"pipeline": p, "registry": [{"file_name": "TAXLOTS", "status": "ARCHIVED", "trailer_row_count": 340000, "raw_row_count": 340000}],
                     "held": [{"model": "stg_taxlot", "total_rows": 340000, "held_rows": 2621}], "intermediate": out, "marts": [{"table": "TAXLOT", "rows": 337379}]})[0]
    assert (row["passed"], row["merged"], row["landed"]) == (337379, 337379, 337379)
    # pipelines.yml carries the stage 2 tables for positions, tax lots, accounts and reference data
    by_id = {p.id: p for p in settings().pipelines}
    assert by_id["file-pos"].intermediate == ("int_position",) and by_id["file-taxlot"].intermediate == ("int_taxlot",)
    assert "int_account" in by_id["file-acct"].intermediate and "int_asset" in by_id["file-ref"].intermediate
