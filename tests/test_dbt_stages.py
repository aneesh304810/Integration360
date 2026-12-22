"""The transformation DAG runs each stage with its own target folder: <dag>/<stage>/target/run_results.json is read like <dag>/target/."""
import json
from datetime import datetime

from conftest import BD


def test_per_stage_target_folders_are_read_with_the_dag_and_stage(tmp_path):
    from integration360.adapters import DbtResultsReader
    root = tmp_path / "artifacts"
    for stage in ("build_stg", "build_int"):
        d = root / "bbh_transformation_dag" / stage / "target"
        d.mkdir(parents=True)
        rr = {"metadata": {"invocation_id": f"inv-{stage}", "generated_at": f"{BD}T05:01:00Z"}, "args": {"vars": {"business_date": "20261216"}},
              "results": [{"unique_id": f"model.hub.{stage}_model", "status": "success", "execution_time": 1.0, "timing": [{"name": "execute", "started_at": f"{BD}T05:00:10Z", "completed_at": f"{BD}T05:00:20Z"}]}]}
        (d / "run_results.json").write_text(json.dumps(rr))
        (d / "manifest.json").write_text(json.dumps({"nodes": {f"model.hub.{stage}_model": {"resource_type": "model", "name": f"{stage}_model", "schema": "S", "depends_on": {"nodes": []}}}, "sources": {}}))
    rdr = DbtResultsReader(str(root))
    got = rdr.pull(datetime(2026, 1, 1))
    by = {(p["dag_id"], p.get("stage")) for p in got}
    assert ("bbh_transformation_dag", "build_stg") in by and ("bbh_transformation_dag", "build_int") in by
    assert all(p["dag_id"] != "build_stg" for p in got)      # the stage folder is never mistaken for a dag
    mans = rdr.manifests()
    assert {m["dag_id"] for m in mans} == {"bbh_transformation_dag"} and len(mans) == 2
