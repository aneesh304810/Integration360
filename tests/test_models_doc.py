"""Models and their transformation logic, from the manifest: what the YAML documented, how the model is built, each column's rule."""
from conftest import BD


def test_models_and_logic_from_the_manifest(client, observed):
    from test_lineage import manifest
    man = manifest()
    # a little YAML documentation and config on one model, as dbt carries it into the manifest
    stg = man["nodes"]["model.hub.stg_account"]
    stg["description"] = "Accounts as the provider states them, typed, one business date, with the DQ status."
    stg["config"] = {"materialized": "view"}
    stg["columns"] = {"account_base_currency": {"name": "account_base_currency", "description": "ISO currency of the account's base", "data_type": "varchar2(3)"}}
    stg["original_file_path"] = "models/staging/stg_account.sql"
    man["nodes"]["model.hub.holding_account"]["config"] = {"materialized": "incremental", "incremental_strategy": "merge", "unique_key": ["account_key"]}
    client.post("/integration360/ingest/manifest", json={"dag_id": "swp_account_processing", "manifest": man})
    ms = client.get("/integration360/lineage/swp_account_processing/models", params={"date": BD}).json()
    assert ms["available"] and [l["layer"] for l in ms["layers"]] == ["file", "RAW", "staging and intermediate", "marts"]
    by = {m["name"]: m for m in ms["models"]}
    assert by["stg_account"]["materialized"] == "view" and by["stg_account"]["description"].startswith("Accounts as the provider") and by["stg_account"]["path"] == "models/staging/stg_account.sql"
    assert by["stg_account"]["reads"] == ["raw_accounts"] and by["stg_account"]["read_by"] == ["int_account"] and by["stg_account"]["ctes"] == 2 and by["stg_account"]["tests"] >= 1
    assert by["stg_account"]["held"] == 12 and by["stg_account"]["required"] == ["ACCOUNT_NUMBER", "ACCOUNT_ID", "ACCOUNT_BASE_CURRENCY"]
    assert by["holding_account"]["materialized"] == "incremental" and by["holding_account"]["incremental_strategy"] == "merge" and by["holding_account"]["unique_key"] == ["account_key"] and by["holding_account"]["aggregates"] == ["COUNT"]
    assert by["raw_accounts"]["resource_type"] == "source" and by["raw_accounts"]["materialized"] == "source"
    # one model in full
    m = client.get("/integration360/lineage/swp_account_processing/model/stg_account", params={"date": BD}).json()
    assert m["doc"]["materialized"] == "view" and m["logic"]["ctes"] == ["src", "typed"] and m["logic"]["reads"][0]["relation"] == "typed"
    assert any(c["name"] == "src" and c["reads"] == ["CPX.RAW_ACCOUNTS"] and c["filters"] and "BUSINESS_DATE" in c["filters"][0] for c in m["logic"]["cte_detail"])
    cols = {c["column"]: c for c in m["columns"]}
    assert cols["ACCOUNT_BASE_CURRENCY"]["description"] == "ISO currency of the account's base" and cols["ACCOUNT_BASE_CURRENCY"]["rule"] == "UPPER(TRIM(ACCOUNT_BASE_CURRENCY))"
    assert cols["ACCOUNT_BASE_CURRENCY"]["from"] == ["RAW_ACCOUNTS.ACCOUNT_BASE_CURRENCY"] and cols["ACCOUNT_BASE_CURRENCY"]["held"] == 12 and cols["ACCOUNT_BASE_CURRENCY"]["required"]
    assert cols["ACCOUNT_BASE_CURRENCY"]["tests"][0]["kind"] == "not_null" and cols["DQ_STATUS_CD"]["rule"].startswith("CASE WHEN")
    assert m["read_by"] == ["int_account"] and m["reads"] == ["raw_accounts"]
    # the mart: a join-free aggregate with a group by; the whole SQL is nowhere in the answer
    h = client.get("/integration360/lineage/swp_account_processing/model/holding_account").json()
    assert h["logic"]["group_by"] == ["i.account_id", "i.base_ccy"] and h["logic"]["aggregates"] == ["COUNT"] and h["logic"]["reads"][0]["relation"] == "CPX.INT_ACCOUNT"
    import json
    assert "SELECT" not in json.dumps(h) and "FROM CPX" not in json.dumps(h)
    assert client.get("/integration360/lineage/swp_account_processing/model/nope").status_code == 404
