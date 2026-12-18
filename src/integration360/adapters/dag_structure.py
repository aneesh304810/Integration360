"""The shape of a deployed DAG, from Airflow itself: the serialised DAG in the metadata database (what the scheduler
runs), or the REST API's task list. Tasks, their types, the edges between them, each task's dbt selector when it has
one, and a layered order for drawing. Nothing here runs or reads DAG source: the serialised form is the truth, and the
only free text kept (doc_md) is redacted and cut."""
from __future__ import annotations

import fnmatch
import json
import re
import zlib

from ..services.redactor import redact

# the selector after --select/-s/--models/-m: one or more tokens up to the next flag or quote; a token never starts with "-"
_SELECT = re.compile(r"(?:--select|--models|--model|(?<=\s)-s|(?<=\s)-m)\s+((?!-)[^\s'\"]+(?:\s+(?!-)[A-Za-z0-9_+*:@./,\-]+)*)", re.I)


def unwrap(v):
    """Airflow serialises values as {"__var": ..., "__type": ...}; strip the wrappers at every depth."""
    while isinstance(v, dict) and "__var" in v:
        v = v["__var"]
    if isinstance(v, dict):
        return {k: unwrap(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [unwrap(x) for x in v]
    return v


def _strings(v, out: list, depth: int = 0):
    if depth > 6:
        return
    if isinstance(v, str):
        out.append(v)
    elif isinstance(v, dict):
        for k, x in v.items():
            if k in ("select", "models", "selector", "exclude", "dbt_select"):
                if isinstance(x, (list, tuple)):
                    out.append("--select " + " ".join(str(i) for i in x))
                elif x:
                    out.append("--select " + str(x))
            _strings(x, out, depth + 1)
    elif isinstance(v, (list, tuple)):
        for x in v:
            _strings(x, out, depth + 1)


def find_selector(task: dict) -> str:
    """The dbt selector a task runs, when one is visible in its arguments (a bash command's --select, a select kwarg)."""
    found: list[str] = []
    _strings({k: v for k, v in task.items() if k not in ("doc_md", "doc")}, found)
    for s in found:
        m = _SELECT.search(" " + s)
        if m:
            return m.group(1).strip()[:200]
    return ""


def layer(tasks: list[dict]) -> int:
    """Longest-path layering: level 0 = roots; a task sits one past its deepest upstream. Returns the number of levels."""
    ids = {t["task_id"] for t in tasks}
    ups: dict[str, set] = {t["task_id"]: set() for t in tasks}
    for t in tasks:
        for d in t.get("downstream") or []:
            if d in ups:
                ups[d].add(t["task_id"])
    level: dict[str, int] = {}

    def lv(tid: str, seen: frozenset) -> int:
        if tid in level:
            return level[tid]
        if tid in seen or not ups.get(tid):
            level[tid] = 0
            return 0
        level[tid] = 1 + max(lv(u, seen | {tid}) for u in ups[tid] if u in ids)
        return level[tid]
    for t in tasks:
        t["level"] = lv(t["task_id"], frozenset())
    return (max(level.values()) + 1) if level else 0


def _task(t: dict) -> dict:
    t = unwrap(t)
    tid = str(t.get("task_id") or "")
    ttype = str(t.get("task_type") or t.get("_task_type") or t.get("_operator_name") or t.get("operator_name") or "task")
    down = t.get("downstream_task_ids") or t.get("_downstream_task_ids") or []
    group = t.get("task_group") or ""
    return {"task_id": tid, "task_type": ttype, "downstream": sorted(str(d) for d in down), "doc": redact(str(t.get("doc_md") or t.get("doc") or ""), 400),
            "selector": find_selector(t), "pool": str(t.get("pool") or ""), "retries": t.get("retries"), "group": str(group) if isinstance(group, str) else ""}


def parse_serialized_dag(payload, dag_id: str) -> dict | None:
    """The serialised DAG (Airflow 2.x and 3.x): a JSON document, possibly as text or zlib-compressed bytes."""
    if payload is None:
        return None
    if isinstance(payload, (bytes, bytearray)):
        try:
            payload = zlib.decompress(bytes(payload))
        except zlib.error:
            pass
        payload = payload.decode("utf-8", "replace") if isinstance(payload, (bytes, bytearray)) else payload
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except ValueError:
            return None
    d = unwrap(payload)
    dag = d.get("dag") if isinstance(d, dict) and isinstance(d.get("dag"), dict) else d
    if not isinstance(dag, dict):
        return None
    tasks = [_task(t) for t in (dag.get("tasks") or []) if isinstance(unwrap(t), dict)]
    tasks = [t for t in tasks if t["task_id"]]
    sched = dag.get("schedule_interval")
    if isinstance(sched, dict):
        sched = sched.get("expression") or sched.get("__type") or ""
    if not sched and isinstance(dag.get("timetable"), dict):
        tt = dag["timetable"]
        sched = (tt.get("expression") if isinstance(tt, dict) else None) or (tt.get("__var") or {}).get("expression") if isinstance(tt.get("__var"), dict) else tt.get("expression")
    levels = layer(tasks)
    return {"dag_id": str(dag.get("dag_id") or dag.get("_dag_id") or dag_id), "doc": redact(str(dag.get("doc_md") or ""), 600), "schedule": str(sched or ""),
            "tasks": tasks, "edges": [[t["task_id"], d] for t in tasks for d in t["downstream"]], "levels": levels, "source": "serialized_dag"}


def parse_rest(dag: dict, tasks: list[dict], dag_id: str) -> dict:
    """The REST API's /dags/{id} and /dags/{id}/tasks, in the same shape."""
    out = []
    for t in tasks or []:
        out.append({"task_id": str(t.get("task_id") or ""), "task_type": str(((t.get("class_ref") or {}).get("class_name")) or t.get("operator_name") or "task"),
                    "downstream": sorted(str(d) for d in (t.get("downstream_task_ids") or [])), "doc": redact(str(t.get("doc_md") or ""), 400),
                    "selector": find_selector(t), "pool": str(t.get("pool") or ""), "retries": t.get("retries"), "group": ""})
    out = [t for t in out if t["task_id"]]
    levels = layer(out)
    sched = dag.get("timetable_summary") or dag.get("schedule_interval") or ""
    if isinstance(sched, dict):
        sched = sched.get("value") or sched.get("__type") or ""
    return {"dag_id": str(dag.get("dag_id") or dag_id), "doc": redact(str(dag.get("doc_md") or ""), 600), "schedule": str(sched or ""),
            "tasks": out, "edges": [[t["task_id"], d] for t in out for d in t["downstream"]], "levels": levels, "source": "rest"}


def models_for_selector(selector: str, models: dict) -> list[str]:
    """Which dbt models a selector names: tag:x, path:..., a name or a glob, with +/@ graph operators ignored. models = {name: {tags, fqn}}."""
    if not selector or not models:
        return []
    hits: set[str] = set()
    for tok in re.split(r"[\s,]+", selector.strip()):
        tok = tok.strip().strip("+@").split("+")[0].strip("+")
        if not tok:
            continue
        if tok.lower().startswith("tag:"):
            tag = tok[4:].lower()
            hits |= {n for n, m in models.items() if tag in [str(x).lower() for x in (m.get("tags") or [])]}
        elif tok.lower().startswith("path:"):
            seg = tok[5:].strip("/").split("/")[-1].lower()
            hits |= {n for n, m in models.items() if seg in [str(x).lower() for x in (m.get("fqn") or [])]}
        elif tok.lower().startswith(("resource_type:", "config.", "source:", "exposure:", "state:", "result:")):
            continue
        else:
            name = tok.lower()
            hits |= {n for n in models if fnmatch.fnmatch(n.lower(), name)}
    return sorted(hits)[:60]


def with_states(structure: dict, run: dict | None, models: dict | None) -> dict:
    """The structure with one run's task states folded in (mapped tasks rolled up per task id) and each task's models."""
    out = dict(structure)
    by: dict[str, list] = {}
    for t in (run or {}).get("tasks") or []:
        by.setdefault(str(t.get("task_id")), []).append(t)
    rank = {"failed": 5, "upstream_failed": 4, "up_for_retry": 4, "running": 3, "queued": 2, "skipped": 1, "success": 0}
    tasks = []
    for t in structure.get("tasks") or []:
        inst = by.get(t["task_id"]) or []
        st = max((str(i.get("state") or "") for i in inst), key=lambda s: rank.get(s, -1), default=None)
        dur = sum(float(i.get("duration_s") or 0) for i in inst) if inst else None
        err = next((i.get("error_code") for i in inst if i.get("error_code")), None)
        mapped = [i for i in inst if (i.get("map_index") if i.get("map_index") is not None else -1) >= 0]
        tasks.append({**t, "state": st, "tries": max((int(i.get("try_number") or 0) for i in inst), default=None), "duration_s": dur, "error_code": err,
                      "instances": len(inst), "mapped": len(mapped), "failed_instances": sum(1 for i in inst if str(i.get("state")) == "failed"),
                      "models": models_for_selector(t.get("selector") or "", models or {})})
    out["tasks"] = tasks
    out["run"] = {k: run.get(k) for k in ("run_key", "run_id", "business_date", "state", "started_at", "ended_at")} if run else None
    return out
