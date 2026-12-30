"""The cost meter and the control evidence: minutes and rows the hub recorded, priced by the rates file; one business
date's evidence with every line naming its source."""
from datetime import datetime

from conftest import BD


def test_cost_meter_prices_the_minutes_the_hub_recorded(client, observed):
    r = client.get("/integration360/cost", params={"days": 31, "to": BD}).json()
    assert r["currency"] == "USD" and r["rates"]["hub"]["worker_minute"] > 0 and r["rates"]["databricks"]["dbu_price"] > 0
    d = next(x for x in r["dates"] if x["business_date"] == BD)
    # the fixture's positions run: 31 minutes of tasks across discover, two mapped files, the gate and dbt_build; cash failed in under two
    assert d["runs"] >= 3 and d["task_min"] > 30 and d["ingestion_min"] > 0 and d["hub_cost"] > 0 and d["databricks_cost"] > 0
    assert d["files_loaded"] >= 9 and d["rows_loaded"] >= 48210 + 3120 + 800 and d["hub_per_million_rows"] is not None
    assert r["totals"]["dates"] >= 1 and r["totals"]["hub_cost"] == round(sum(x["hub_cost"] for x in r["dates"]), 4)
    assert "placeholders" in r["note"]           # nobody has set the rates yet, and the meter says so
    assert r["window"]["to"] == BD


def test_cost_report_reads_roles_from_the_pipelines(env):
    from integration360.engine.cost import cost_report, DEFAULT_RATES
    import dataclasses
    p = [dataclasses.replace(x, dag_id="bbh_file_ingestion", transformation_dag_id="bbh_transformation_dag") if x.channel == "file" else x for x in env.pipelines]
    runs = [{"run_key": "a", "dag_id": "bbh_file_ingestion", "business_date": "20261216", "state": "success", "started_at": datetime(2026, 12, 17, 4), "ended_at": datetime(2026, 12, 17, 4, 20)},
            {"run_key": "b", "dag_id": "bbh_transformation_dag", "business_date": "2026-12-16", "state": "success", "started_at": datetime(2026, 12, 17, 5), "ended_at": datetime(2026, 12, 17, 5, 30)}]
    tasks = [{"run_key": "a", "task_id": "process_file", "map_index": 0, "duration_s": 600.0}, {"run_key": "a", "task_id": "process_file", "map_index": 1, "duration_s": 300.0},
             {"run_key": "b", "task_id": "dbt_int", "duration_s": 1200.0}]
    rates = {k: (dict(v) if isinstance(v, dict) else v) for k, v in DEFAULT_RATES.items()}
    rates["hub"]["worker_minute"] = 0.01; rates["databricks"].update({"dbu_per_hour": 2, "dbu_price": 0.5, "vm_per_hour": 0, "startup_minutes": 0, "efficiency": 1.0})
    rep = cost_report(runs, tasks, p, lambda bd: {"EOD_POSITIONS": {"status": "ARCHIVED", "raw_row_count": 1_000_000}}, rates)
    d = rep["dates"][0]
    assert d["business_date"] == "2026-12-16" and d["ingestion_min"] == 15.0 and d["transformation_min"] == 20.0 and d["task_min"] == 35.0
    assert d["hub_cost"] == 0.35 and d["databricks_cost"] == round(35 / 60 * 1.0, 4) and d["hub_per_million_rows"] == 0.35
    assert rep["totals"]["hub_per_date"] == 0.35


def test_control_evidence_for_a_business_date(client, observed):
    ev = client.get("/integration360/evidence", params={"date": BD}).json()
    s = ev["summary"]
    assert ev["business_date"] == BD and ev["status"] in ("red", "amber", "green")
    # deliveries: expected from the pipelines, received from the registry, the control total judged per file
    by = {d["interface"]: d for d in ev["deliveries"]}
    assert by["EOD_POSITIONS"]["control_total"] == "held" and by["EOD_POSITIONS"]["file_rows"] == 48210 and by["EOD_POSITIONS"]["received_at"]
    assert by["RECCASHACTIVITIES"]["control_total"] == "refused" and by["RECCASHACTIVITIES"]["error_code"] == "TRAILER_COUNT_MISMATCH"
    assert by["ACCOUNTS"]["control_total"] == "not loaded" and by["FEECOMPUTATION"]["status"] == "ABSENT" and by["FEECOMPUTATION"]["expected"]
    assert s["control_totals"]["held"] >= 9 and s["control_totals"]["absent"] >= 4 and s["expected"] >= 10
    # runs, tests, verdicts, access
    assert any(r["state"] == "failed" and r["failed_task"] == "process_file" for r in ev["runs"])
    assert s["runs"] >= 3 and ev["tests"]["counts"]["pass"] + ev["tests"]["counts"]["fail"] + ev["tests"]["counts"]["warn"] >= 1
    assert any(p["pipeline_id"] == "file-cash" and p["status"] == "red" for p in ev["pipelines"])
    assert ev["access"]["lookups"] == 0 and ev["sources"]["deliveries"].startswith("FILE_REGISTRY")
    # no secret from the registry's error detail leaks into the evidence
    assert "hunter2" not in client.get("/integration360/evidence", params={"date": BD}).text
    # the document
    md = client.get("/integration360/evidence", params={"date": BD, "format": "md"})
    assert md.headers["content-type"].startswith("text/markdown") and "# Control evidence" in md.text and "| EOD_POSITIONS | ARCHIVED |" in md.text and "## Sources" in md.text
    assert "hunter2" not in md.text

