"""ADP-5 dbt_results_reader: pull mode over the artifacts a dbt run leaves behind.
Every run_results.json under the artifacts directory newer than the watermark
is read with its manifest.json and sources.json. The dag id is the folder that
holds the target folder (<dir>/<dag_id>/target/run_results.json), or the
default when there is one project. The payload has the push-mode shape."""
from __future__ import annotations

import glob
import json
import os
from datetime import datetime
from pathlib import Path

from ..ingest.parse import bd


class DbtResultsReader:
    def __init__(self, artifacts_dir: str, default_dag: str = "dbt"):
        self.dir, self.default_dag = artifacts_dir, default_dag
        self.reason = ""

    @property
    def available(self) -> bool:
        return bool(self.dir) and os.path.isdir(self.dir)

    def pull(self, since: datetime | None = None) -> list[dict]:
        if not self.available:
            self.reason = "artifacts directory not set or not found"
            return []
        out = []
        for rr in sorted(glob.glob(os.path.join(self.dir, "**", "run_results.json"), recursive=True)):
            mtime = datetime.utcfromtimestamp(os.path.getmtime(rr))
            if since and mtime <= since.replace(tzinfo=None):
                continue
            target = Path(rr).parent
            dag = target.parent.name if target.name == "target" and target.parent != Path(self.dir) else self.default_dag
            payload = {"dag_id": dag, "run_results": _load(rr), "manifest": _slim(_load(target / "manifest.json")), "sources": _load(target / "sources.json"), "artifact_mtime": mtime.isoformat()}
            if not payload["run_results"]:
                continue
            vars_ = ((payload["run_results"].get("args") or {}).get("vars") or {})
            if isinstance(vars_, str):
                try:
                    vars_ = json.loads(vars_)
                except ValueError:
                    vars_ = {}
            payload["business_date"] = bd(vars_.get("business_date")) or vars_.get("business_date")
            out.append(payload)
        return out


    def manifests(self) -> list[dict]:
        """Every manifest.json under the artifacts directory with its catalog.json, for the lineage builder. Full, not slim: the builder parses and drops the SQL."""
        if not self.available:
            return []
        out = []
        for mp in sorted(glob.glob(os.path.join(self.dir, "**", "manifest.json"), recursive=True)):
            target = Path(mp).parent
            dag = target.parent.name if target.name == "target" and target.parent != Path(self.dir) else self.default_dag
            man = _load(mp)
            if not man or not (man.get("nodes") or man.get("sources")):
                continue
            out.append({"dag_id": dag, "path": mp, "manifest": man, "catalog": _load(target / "catalog.json"), "mtime": datetime.utcfromtimestamp(os.path.getmtime(mp)).isoformat()})
        return out


def _load(path) -> dict | None:
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _slim(m: dict | None) -> dict | None:
    """Only what the ingest needs from a manifest: node type, name, column, test metadata, dependencies."""
    if not m:
        return None
    keep = ("resource_type", "name", "column_name", "test_metadata", "attached_node", "depends_on", "config")
    nodes = {k: {kk: v.get(kk) for kk in keep if kk in v} for k, v in (m.get("nodes") or {}).items()}
    sources = {k: {kk: v.get(kk) for kk in ("resource_type", "name") if kk in v} for k, v in (m.get("sources") or {}).items()}
    return {"nodes": nodes, "sources": sources}
