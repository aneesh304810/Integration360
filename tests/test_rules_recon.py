"""Transformation rules reconciled for a date: the rule per derived column, what guards it, what it did to the rows."""
from conftest import BD


def test_rules_reconciled_for_the_date(client, observed):
    from test_lineage import manifest
    client.post("/integration360/ingest/manifest", json={"dag_id": "swp_account_processing", "manifest": manifest()})
    r = client.get("/integration360/rules", params={"date": BD, "dag_id": "swp_account_processing"}).json()
    assert r["business_date"] == BD and len(r["pipelines"]) == 1
    p = r["pipelines"][0]
    assert p["available"] and p["flow"]["loaded"] >= 0 and "ACCOUNTS" in p["interfaces"]
    by = {m["model"]: m for m in p["models"]}
    assert "stg_account" in by and by["stg_account"]["stage"] == "STG2" and "holding_account" in by and by["holding_account"]["stage"] == "DWH"
    rules = {x["column"]: x for x in by["stg_account"]["rules"]}
    # the rule is the column's own expression, the sources are named, the DQ status column derives from the required ones
    assert rules["ACCOUNT_BASE_CURRENCY"]["rule"] == "UPPER(TRIM(ACCOUNT_BASE_CURRENCY))" and rules["ACCOUNT_BASE_CURRENCY"]["from"] == ["RAW_ACCOUNTS.ACCOUNT_BASE_CURRENCY"]
    assert rules["DQ_STATUS_CD"]["rule"].startswith("CASE WHEN") and len(rules["DQ_STATUS_CD"]["from"]) == 6   # the three required columns, from RAW and from the model itself
    # the held rows on the column make it "held"; a column with a passing test is "proven"; one nothing checks is "unguarded"
    assert rules["ACCOUNT_BASE_CURRENCY"]["verdict"] == "held" and rules["ACCOUNT_BASE_CURRENCY"]["held"] == 12 and rules["ACCOUNT_BASE_CURRENCY"]["reason"] == "MISSING_ACCOUNT_BASE_CURRENCY"
    assert rules["ACCOUNT_DISPLAY_NAME"]["verdict"] == "unguarded" and rules["ACCOUNT_NUMBER"]["verdict"] == "required"
    assert by["stg_account"]["rules"][0]["verdict"] == "held"      # worst first
    assert p["summary"]["rules"] == sum(len(m["rules"]) for m in p["models"]) and p["summary"]["held"] == 1
    # the rules are the pipeline's own: its declared staging and intermediate models and the marts they feed, never the
    # lineage closure, which in a joined project would hand every pipeline the whole dbt project
    from integration360.engine.rules_recon import _own_models
    class P:  # a pipeline that declares one staging model nobody else's chain reaches
        staging, intermediate, marts = ("stg_other",), (), ()
    g = {"nodes": [{"id": "a", "stage": "STG2", "table": "STG_OTHER", "model_name": "stg_other", "resource_type": "model"},
                   {"id": "b", "stage": "STG2", "table": "STG_ACCOUNT", "model_name": "stg_account", "resource_type": "model"},
                   {"id": "c", "stage": "DWH", "table": "HOLDING_OTHER", "model_name": "holding_other", "resource_type": "model"},
                   {"id": "d", "stage": "DWH", "table": "HOLDING_ACCOUNT", "model_name": "holding_account", "resource_type": "model"}],
         "edges": [{"from": "a", "to": "c"}, {"from": "b", "to": "d"}, {"from": "a", "to": "b"}]}
    assert _own_models(P(), g) == {"stg_other", "holding_other"}
    class Q:
        staging, intermediate, marts = (), (), ()
    assert _own_models(Q(), g) is None
    # every pipeline when no dag is given; a pipeline without a manifest says so
    allp = client.get("/integration360/rules", params={"date": BD}).json()["pipelines"]
    assert any(x["dag_id"] == "swp_account_processing" and x["available"] for x in allp)
    assert all("available" in x and "flow" in x and "models" in x for x in allp) and len(allp) >= 3
