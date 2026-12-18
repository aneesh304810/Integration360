"""The deployed DAG's shape: from the serialised DAG or the REST task list, laid out in levels, with one run's states folded in."""
import json
import zlib

from conftest import BD


def _airflow2_payload():
    """What Airflow 2.x keeps in serialized_dag.data: {"__version", "dag": {...}} with __var wrappers on the odd value."""
    return {"__version": 1, "dag": {
        "_dag_id": "swp_positions_processing", "schedule_interval": {"__type": "timedelta", "__var": 86400}, "doc_md": "Positions, nightly.",
        "tasks": [
            {"task_id": "discover_work_items", "_task_type": "PythonOperator", "_downstream_task_ids": ["process_file"], "pool": "default_pool", "retries": 1},
            {"task_id": "process_file", "_task_type": "PythonOperator", "_downstream_task_ids": ["completeness_and_sla"], "expand_input": {"__type": "dict", "__var": {"work_item": {"__type": "xcom_ref", "__var": {"task_id": "discover_work_items"}}}}},
            {"task_id": "completeness_and_sla", "_task_type": "BranchPythonOperator", "_downstream_task_ids": ["dbt_build", "notify"]},
            {"task_id": "dbt_build", "_task_type": "BashOperator", "_downstream_task_ids": ["notify"],
             "bash_command": "cd /work && dbt build --select tag:stg+ --target enrich --vars '{\"business_date\": \"{{ ds_nodash }}\"}'", "doc_md": "See host-a.example.internal for the profile."},
            {"task_id": "notify", "_task_type": "EmptyOperator", "_downstream_task_ids": []},
        ]}}


def test_parse_serialized_dag_handles_wrappers_compression_levels_and_selectors():
    from integration360.adapters.dag_structure import parse_serialized_dag
    st = parse_serialized_dag(zlib.compress(json.dumps(_airflow2_payload()).encode()), "x")
    assert st["dag_id"] == "swp_positions_processing" and st["source"] == "serialized_dag" and st["levels"] == 5
    by = {t["task_id"]: t for t in st["tasks"]}
    assert [by[t]["level"] for t in ("discover_work_items", "process_file", "completeness_and_sla", "dbt_build", "notify")] == [0, 1, 2, 3, 4]
    assert by["dbt_build"]["task_type"] == "BashOperator" and by["dbt_build"]["selector"] == "tag:stg+"
    assert by["completeness_and_sla"]["downstream"] == ["dbt_build", "notify"]
    assert ["discover_work_items", "process_file"] in st["edges"] and len(st["edges"]) == 5
    # the hostname in the doc is redacted, nothing of the command survives
    assert "example.internal" not in json.dumps(st) and "/work" not in json.dumps(st)
    # the same text uncompressed, and nonsense
    assert parse_serialized_dag(json.dumps(_airflow2_payload()), "x")["levels"] == 5
    assert parse_serialized_dag("not json", "x") is None and parse_serialized_dag(None, "x") is None


def test_models_for_selector_resolves_tags_paths_names_and_globs():
    from integration360.adapters.dag_structure import models_for_selector
    models = {"stg_account": {"tags": ["stg"], "fqn": ["hub", "staging", "stg_account"]}, "stg_asset": {"tags": ["stg"], "fqn": ["hub", "staging", "stg_asset"]},
              "int_account": {"tags": ["int"], "fqn": ["hub", "intermediate", "int_account"]}, "holding_account": {"tags": ["imds"], "fqn": ["hub", "marts", "imds", "holding_account"]}}
    assert models_for_selector("tag:stg+", models) == ["stg_account", "stg_asset"]
    assert models_for_selector("+int_account", models) == ["int_account"]
    assert models_for_selector("path:models/marts/imds", models) == ["holding_account"]
    assert models_for_selector("stg_*", models) == ["stg_account", "stg_asset"]
    assert models_for_selector("tag:stg tag:int", models) == ["int_account", "stg_account", "stg_asset"]
    assert models_for_selector("", models) == [] and models_for_selector("tag:x", {}) == []


def test_dag_endpoint_folds_the_runs_states_into_the_rest_shape(client, observed):
    r = client.get(f"/integration360/dag/swp_cash_processing?date={BD}").json()
    assert r["available"] and r["source"] == "rest" and r["schedule"] == "0 4 * * 1-5" and r["levels"] == 4
    by = {t["task_id"]: t for t in r["tasks"]}
    assert by["process_file"]["state"] == "failed" and by["process_file"]["tries"] == 2 and by["process_file"]["mapped"] == 1
    assert by["process_file"]["error_code"] == "TRAILER_COUNT_MISMATCH"
    assert by["dbt_build"]["state"] == "upstream_failed" and by["dbt_build"]["selector"] == "tag:stg+" and by["dbt_build"]["doc"].startswith("Builds staging")
    assert by["completeness_and_sla"]["state"] is None            # never ran: no instance for it
    assert r["run"]["state"] == "failed" and r["run"]["business_date"] == BD
    # a DAG Airflow does not know
    miss = client.get("/integration360/dag/no_such_dag").json()
    assert miss["available"] is False and "serialised DAG" in miss["reason"] and miss["tasks"] == []


def test_dag_endpoint_names_the_models_a_task_builds_from_the_manifest(client, observed):
    from test_lineage import manifest
    client.post("/integration360/ingest/manifest", json={"dag_id": "swp_cash_processing", "manifest": manifest()})
    r = client.get(f"/integration360/dag/swp_cash_processing?date={BD}").json()
    by = {t["task_id"]: t for t in r["tasks"]}
    assert by["dbt_build"]["models"] == ["stg_account"] and r["manifest_hash"]   # stg_opaque carries no stg tag
    assert by["discover_work_items"]["models"] == []
