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
    # every pipeline when no dag is given; a pipeline without a manifest says so
    allp = client.get("/integration360/rules", params={"date": BD}).json()["pipelines"]
    assert any(x["dag_id"] == "swp_account_processing" and x["available"] for x in allp)
    assert all("available" in x and "flow" in x and "models" in x for x in allp) and len(allp) >= 3
