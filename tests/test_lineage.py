"""Column lineage from a manifest's compiled SQL, with the day's bad data on the columns it belongs to."""
import json

from conftest import BD

RAW = "CPX.RAW_ACCOUNTS"
STG_SQL = f"""
WITH src AS (SELECT ACCOUNT_NUMBER, ACCOUNT_DISPLAY_NAME, ACCOUNT_ID, ACCOUNT_BASE_CURRENCY, DEFAULT_DISPOSITION_METHOD, ACCOUNT_STATUS_CODE, BUSINESS_DATE, FILE_REGISTRY_ID, FILE_ROW_NUMBER
             FROM {RAW} WHERE BUSINESS_DATE = TO_DATE('20261216','YYYYMMDD')),
typed AS (SELECT TRIM(s.ACCOUNT_NUMBER) AS account_number, s.ACCOUNT_DISPLAY_NAME AS account_display_name, s.ACCOUNT_ID AS account_id,
                 UPPER(TRIM(s.ACCOUNT_BASE_CURRENCY)) AS account_base_currency, s.DEFAULT_DISPOSITION_METHOD AS default_disposition_method,
                 NVL(s.ACCOUNT_STATUS_CODE, 'UNKNOWN') AS account_status_code, s.BUSINESS_DATE AS business_date, s.FILE_REGISTRY_ID AS file_registry_id, s.FILE_ROW_NUMBER AS file_row_number FROM src s)
SELECT t.account_number, t.account_display_name, t.account_id, t.account_base_currency, t.default_disposition_method, t.account_status_code, t.business_date, t.file_registry_id, t.file_row_number,
       CASE WHEN t.account_number IS NULL OR t.account_id IS NULL OR t.account_base_currency IS NULL THEN 'FAIL' ELSE 'PASS' END AS dq_status_cd,
       CASE WHEN t.account_base_currency IS NULL THEN 'MISSING_ACCOUNT_BASE_CURRENCY' ELSE '' END AS dq_fail_reason_cds
FROM typed t"""
INT_SQL = """SELECT a.account_id, a.account_number, a.account_base_currency AS base_ccy, TO_NUMBER(a.account_status_code) * 0 AS status_num
FROM CPX.STG_ACCOUNT a WHERE a.dq_status_cd = 'PASS'"""
MART_SQL = """SELECT i.account_id AS ACCOUNT_KEY, i.base_ccy AS BASE_CURRENCY, COUNT(*) AS N FROM CPX.INT_ACCOUNT i GROUP BY i.account_id, i.base_ccy"""


def manifest():
    return {"metadata": {"invocation_id": "inv-lineage-1"},
            "sources": {"source.hub.raw.raw_accounts": {"resource_type": "source", "name": "raw_accounts", "identifier": "RAW_ACCOUNTS", "schema": "CPX", "relation_name": '"CPX"."RAW_ACCOUNTS"'}},
            "nodes": {
                "model.hub.stg_account": {"resource_type": "model", "name": "stg_account", "schema": "CPX", "relation_name": '"CPX"."STG_ACCOUNT"', "fqn": ["hub", "staging", "stg_account"], "tags": ["stg"],
                                          "depends_on": {"nodes": ["source.hub.raw.raw_accounts"]}, "compiled_code": STG_SQL,
                                          "raw_code": "select ... {{ generate_required_column_dq(['account_number', 'account_id', 'account_base_currency']) }} from {{ source('raw','raw_accounts') }}"},
                "model.hub.int_account": {"resource_type": "model", "name": "int_account", "schema": "CPX", "relation_name": '"CPX"."INT_ACCOUNT"', "fqn": ["hub", "intermediate", "int_account"],
                                          "depends_on": {"nodes": ["model.hub.stg_account"]}, "compiled_code": INT_SQL, "raw_code": "select ..."},
                "model.hub.holding_account": {"resource_type": "model", "name": "holding_account", "schema": "HOLDINGDBO", "relation_name": '"HOLDINGDBO"."HOLDING_ACCOUNT"', "fqn": ["hub", "marts", "imds", "holding_account"],
                                              "tags": ["imds"], "depends_on": {"nodes": ["model.hub.int_account"]}, "compiled_code": MART_SQL, "raw_code": "select ..."},
                "model.hub.stg_opaque": {"resource_type": "model", "name": "stg_opaque", "schema": "CPX", "relation_name": '"CPX"."STG_OPAQUE"', "fqn": ["hub", "staging", "stg_opaque"],
                                         "depends_on": {"nodes": ["source.hub.raw.raw_accounts"]}, "compiled_code": "SELECT * FROM CPX.RAW_ACCOUNTS", "raw_code": "select *"},
                "test.hub.not_null_stg_account_account_base_currency": {"resource_type": "test", "name": "not_null_stg_account_account_base_currency", "column_name": "account_base_currency",
                                                                        "test_metadata": {"name": "not_null"}, "attached_node": "model.hub.stg_account", "depends_on": {"nodes": ["model.hub.stg_account"]}},
            }}


def test_build_resolves_columns_through_ctes_and_the_dq_macro():
    from integration360.lineage import build_from_manifest
    b = build_from_manifest(manifest(), None, "swp_account_processing")
    ids = {n["id"] for n in b["nodes"]}
    assert "STG1:RAW_ACCOUNTS:ACCOUNT_BASE_CURRENCY" in ids and "STG2:STG_ACCOUNT:ACCOUNT_BASE_CURRENCY" in ids and "DWH:HOLDING_ACCOUNT:BASE_CURRENCY" in ids
    e = {(x["from"], x["to"]): x for x in b["edges"]}
    assert e[("STG1:RAW_ACCOUNTS:ACCOUNT_BASE_CURRENCY", "STG2:STG_ACCOUNT:ACCOUNT_BASE_CURRENCY")]["transform"] == "UPPER · TRIM"
    assert e[("STG1:RAW_ACCOUNTS:ACCOUNT_STATUS_CODE", "STG2:STG_ACCOUNT:ACCOUNT_STATUS_CODE")]["kind"] == "trim"
    assert e[("STG2:STG_ACCOUNT:ACCOUNT_STATUS_CODE", "STG2:INT_ACCOUNT:STATUS_NUM")]["kind"] == "ren"
    assert e[("STG2:INT_ACCOUNT:BASE_CCY", "DWH:HOLDING_ACCOUNT:BASE_CURRENCY")]["kind"] == "direct"
    # the sub-layer comes from the model's folder in the project: the lanes of the lineage picture are the project's own
    sub = {m["name"]: m["sublayer"] for m in b["models"].values()}
    assert sub["stg_account"] == "staging" and sub["int_account"] == "intermediate" and sub["holding_account"] == "marts" and sub.get("raw_accounts", "raw") == "raw"
    # the DQ macro: the required columns make the status, the reasons follow it
    assert e[("STG2:STG_ACCOUNT:ACCOUNT_BASE_CURRENCY", "STG2:STG_ACCOUNT:DQ_STATUS_CD")]["label"] == "required"
    assert ("STG2:STG_ACCOUNT:DQ_STATUS_CD", "STG2:STG_ACCOUNT:DQ_FAIL_REASON_CDS") in e
    assert b["models"]["model.hub.stg_account"]["required"] == ["ACCOUNT_NUMBER", "ACCOUNT_ID", "ACCOUNT_BASE_CURRENCY"]
    assert b["models"]["model.hub.stg_account"]["tests"]["ACCOUNT_BASE_CURRENCY"][0]["kind"] == "not_null"
    assert b["unresolved"] == {"model.hub.stg_opaque": "select * in the final projection"}
    # each output column carries its own expression; the model's logic is kept as a structure with every literal masked, and the
    # whole SQL does not survive
    assert e[("STG1:RAW_ACCOUNTS:ACCOUNT_BASE_CURRENCY", "STG2:STG_ACCOUNT:ACCOUNT_BASE_CURRENCY")]["expression"] == "UPPER(TRIM(ACCOUNT_BASE_CURRENCY))"   # composed through the src and typed CTEs
    assert e[("STG2:STG_ACCOUNT:ACCOUNT_BASE_CURRENCY", "STG2:STG_ACCOUNT:DQ_STATUS_CD")]["expression"].startswith("CASE WHEN")
    dump = json.dumps(b)
    assert "20261216" not in dump and "YYYYMMDD" not in dump and "FROM CPX" not in dump and "SELECT" not in dump
    lg = b["models"]["model.hub.stg_account"]["logic"]
    assert lg["ctes"] == ["src", "typed"] and lg["reads"][0]["relation"] == "typed" and lg["cte_detail"][0]["filters"] == ["BUSINESS_DATE = TO_DATE(?, ?)"]


def test_graph_with_the_days_bad_data(client, observed):
    r = client.post("/integration360/ingest/manifest", json={"dag_id": "swp_account_processing", "manifest": manifest()})
    assert r.status_code == 202 and r.json()["edges"] > 10 and r.json()["unresolved"] == 1
    assert any(m["dag_id"] == "swp_account_processing" and m["edges"] > 10 for m in client.get("/integration360/lineage").json()["manifests"])
    g = client.get("/integration360/lineage/swp_account_processing", params={"date": BD}).json()
    assert g["available"] and g["stage_labels"]["SRC"] == "File"
    by = {n["id"]: n for n in g["nodes"]}
    # the file columns sit in front of the RAW table, from the contract, one to one by name
    assert "SRC:ACCOUNTS:ACCOUNT_BASE_CURRENCY" in by and any(e["from"] == "SRC:ACCOUNTS:ACCOUNT_BASE_CURRENCY" and e["to"] == "STG1:RAW_ACCOUNTS:ACCOUNT_BASE_CURRENCY" for e in g["edges"])
    # the 12 held rows land on the required column that held them
    held = by["STG2:STG_ACCOUNT:ACCOUNT_BASE_CURRENCY"]
    assert held["bad"] == 12 and held["reason"] == "MISSING_ACCOUNT_BASE_CURRENCY" and held["status"] == "held" and held["required"]
    assert g["focus"] == "STG2:STG_ACCOUNT:ACCOUNT_BASE_CURRENCY" and g["summary"]["held_rows"] == 12 and g["summary"]["held_columns"] == 1
    # the file behind the RAW table for the date: ACCOUNTS was still LOADING, so loaded-ish, not quarantined
    assert by["SRC:ACCOUNTS:ACCOUNT_NUMBER"]["file"]["status"] == "LOADING"
    # drift: the fake RAW_ACCOUNTS lacks the two newest contract columns and carries one extra
    assert by["STG1:RAW_ACCOUNTS:FIRST_FUNDING_DATE"]["status"] == "missing_in_raw" and by["STG1:RAW_ACCOUNTS:LEGACY_FLAG"]["status"] == "extra_in_raw"
    assert g["summary"]["unresolved_models"] == []   # stg_opaque is not on this pipeline's path
    assert client.get("/integration360/lineage/swp_account_processing", params={"date": BD, "model": "stg_opaque"}).json()["summary"]["unresolved_models"] == ["model.hub.stg_opaque"]
    # trace: from the held column up to the file and down to the mart
    t = client.get("/integration360/lineage/swp_account_processing/trace", params={"node": "STG2:STG_ACCOUNT:ACCOUNT_BASE_CURRENCY", "date": BD}).json()
    assert t["files"][0]["interface"] == "ACCOUNTS" and t["marts"] == ["HOLDING_ACCOUNT"]
    assert any(n["id"] == "DWH:HOLDING_ACCOUNT:BASE_CURRENCY" for n in t["downstream"])
    # a model's own neighbourhood, and a dag with no manifest falls back to the latest one
    g2 = client.get("/integration360/lineage/swp_cash_processing", params={"date": BD, "model": "int_account"}).json()
    assert g2["available"] and {n["table"] for n in g2["nodes"]} >= {"INT_ACCOUNT", "STG_ACCOUNT", "HOLDING_ACCOUNT"}
    assert client.get("/integration360/lineage/swp_account_processing/trace", params={"node": "nope", "date": BD}).status_code == 404


def test_pull_builds_lineage_from_mounted_manifests(sources):
    from integration360.engine.observe import pull
    from integration360.store import repo
    from datetime import datetime
    res = pull(sources, datetime(2026, 12, 1))
    assert res["manifests"] == 1
    m = repo.lineage_manifests()[0]
    assert m["dag_id"] == "swp_positions_processing" and "model.sei_hub.stg_eod_positions" in m["unresolved"]   # slim manifest: no compiled SQL
    assert pull(sources, datetime(2026, 12, 1))["manifests"] == 0   # the same manifest is not built twice
