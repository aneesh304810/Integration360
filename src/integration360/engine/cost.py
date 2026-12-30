"""The cost meter: what each business date cost to run, from the task minutes Airflow recorded and the rows the
registry loaded, priced with the rates in config/cost.yml; beside it, what the same minutes would cost on Databricks
at the rates in the same file. Nothing here is a measurement of money: it is minutes and rows the hub really spent,
multiplied by rates the bank fills in."""
from __future__ import annotations

from datetime import datetime

import yaml

from ..config import config_path

DEFAULT_RATES = {"currency": "USD",
                 "hub": {"worker_minute": 0.012, "oracle_minute": 0.0, "per_run": 0.0, "platform_per_day": 0.0},
                 "databricks": {"dbu_per_hour": 2.0, "dbu_price": 0.15, "vm_per_hour": 0.40, "startup_minutes": 3, "efficiency": 1.0, "platform_per_day": 0.0}}


def load_rates(path: str = "config/cost.yml") -> dict:
    p = config_path(path)
    out = {k: (dict(v) if isinstance(v, dict) else v) for k, v in DEFAULT_RATES.items()}
    if p.exists():
        doc = yaml.safe_load(p.read_text()) or {}
        for k in ("hub", "databricks"):
            for kk, v in (doc.get(k) or {}).items():
                try:
                    out[k][kk] = float(v)
                except (TypeError, ValueError):
                    pass
        if doc.get("currency"):
            out["currency"] = str(doc["currency"])
    out["file"] = str(p)
    return out


def _minutes(t: dict) -> float:
    d = t.get("duration_s")
    if d is not None:
        return float(d) / 60.0
    st, en = t.get("started_at"), t.get("ended_at")
    if isinstance(st, datetime) and isinstance(en, datetime):
        return (en - st).total_seconds() / 60.0
    return 0.0


def _bd(v) -> str:
    s = str(v or "")
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:]}"
    return s[:10]


def cost_report(runs: list[dict], tasks: list[dict], pipelines, file_states_for, rates: dict, dates: list[str] | None = None) -> dict:
    """Per business date: the minutes spent by role (ingestion, transformation, other), the runs, the files and rows loaded,
    and the two prices. `file_states_for(bd)` returns the registry snapshot the store keeps for the date."""
    ing = {p.dag_id for p in pipelines if p.channel == "file"}
    tr = {p.transformation_dag_id for p in pipelines if getattr(p, "transformation_dag_id", "")}
    role_of = lambda dag: "transformation" if dag in tr else ("ingestion" if dag in ing else "other")
    by_run: dict = {}
    for t in tasks:
        by_run.setdefault(t["run_key"], []).append(t)
    days: dict = {}
    for r in runs:
        bd = _bd(r.get("business_date"))
        if not bd or (dates and bd not in dates):
            continue
        d = days.setdefault(bd, {"business_date": bd, "runs": 0, "ingestion_min": 0.0, "transformation_min": 0.0, "other_min": 0.0, "wall_min": 0.0, "tasks": 0, "failed_runs": 0})
        d["runs"] += 1
        if str(r.get("state")) == "failed":
            d["failed_runs"] += 1
        ts = by_run.get(r["run_key"], [])
        mins = sum(_minutes(t) for t in ts)
        if not ts:
            mins = _minutes(r)
        d[f"{role_of(r.get('dag_id'))}_min"] += mins
        d["tasks"] += len(ts)
        d["wall_min"] += _minutes(r)
    h, b = rates["hub"], rates["databricks"]
    db_hour = b["dbu_per_hour"] * b["dbu_price"] + b["vm_per_hour"]
    out = []
    for bd in sorted(days):
        d = days[bd]
        task_min = d["ingestion_min"] + d["transformation_min"] + d["other_min"]
        states = file_states_for(bd) or {}
        files = [s for s in states.values() if str(s.get("status")) == "ARCHIVED"]
        rows = sum(int(s.get("raw_row_count") or 0) for s in files)
        hub_cost = task_min * h["worker_minute"] + task_min * h["oracle_minute"] + d["runs"] * h["per_run"] + h["platform_per_day"]
        db_min = task_min * b["efficiency"] + d["runs"] * b["startup_minutes"]
        db_cost = db_min / 60.0 * db_hour + b["platform_per_day"]
        out.append({**{k: (round(v, 2) if isinstance(v, float) else v) for k, v in d.items()}, "task_min": round(task_min, 2), "files_loaded": len(files), "rows_loaded": rows,
                    "hub_cost": round(hub_cost, 4), "databricks_cost": round(db_cost, 4), "databricks_min": round(db_min, 2),
                    "hub_per_million_rows": round(hub_cost / rows * 1_000_000, 4) if rows else None,
                    "databricks_per_million_rows": round(db_cost / rows * 1_000_000, 4) if rows else None})
    n = len(out)
    tot = {"dates": n, "runs": sum(x["runs"] for x in out), "task_min": round(sum(x["task_min"] for x in out), 2),
           "ingestion_min": round(sum(x["ingestion_min"] for x in out), 2), "transformation_min": round(sum(x["transformation_min"] for x in out), 2),
           "files_loaded": sum(x["files_loaded"] for x in out), "rows_loaded": sum(x["rows_loaded"] for x in out),
           "hub_cost": round(sum(x["hub_cost"] for x in out), 4), "databricks_cost": round(sum(x["databricks_cost"] for x in out), 4)}
    tot["hub_per_date"] = round(tot["hub_cost"] / n, 4) if n else None
    tot["databricks_per_date"] = round(tot["databricks_cost"] / n, 4) if n else None
    tot["hub_per_million_rows"] = round(tot["hub_cost"] / tot["rows_loaded"] * 1_000_000, 4) if tot["rows_loaded"] else None
    tot["databricks_per_million_rows"] = round(tot["databricks_cost"] / tot["rows_loaded"] * 1_000_000, 4) if tot["rows_loaded"] else None
    placeholders = rates.get("file", "").endswith("cost.yml") and h["worker_minute"] == DEFAULT_RATES["hub"]["worker_minute"] and b["dbu_price"] == DEFAULT_RATES["databricks"]["dbu_price"]
    return {"currency": rates["currency"], "rates": {"hub": h, "databricks": b, "file": rates.get("file", "")}, "dates": out, "totals": tot,
            "note": ("the rates are the placeholders shipped in config/cost.yml: set them from the platform chargeback and the cloud price list before quoting a number"
                     if placeholders else "minutes and rows are what the hub recorded; the rates come from config/cost.yml")}
