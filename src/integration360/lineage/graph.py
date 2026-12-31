"""The lineage graph for a pipeline or a model on a business date, in the shape
CP 360's column-wire drawing already reads: nodes with stage, table and column;
edges with kind, label and transform. On top of the manifest's edges this adds
the file columns in front of each RAW table (from the schema registry, one to
one by name, the way the loader maps them) and the day's bad data on the
columns it belongs to: rows held in staging on the required column that held
them, failing and warning tests on the column they guard, a quarantined or
absent file on every column of that file, and schema drift on the RAW column
the contract and the table disagree about."""
from __future__ import annotations

import re

from ..config import Settings
from ..store import repo

STAGE_LABELS = {"SRC": "File", "STG1": "RAW", "STG2": "Staging and intermediate", "DWH": "Marts"}
ORDER = {"SRC": 0, "STG1": 1, "STG2": 2, "DWH": 3}


def _closure(nodes: list[dict], edges: list[dict], seed_models: set, up: bool = True, down: bool = True) -> set:
    """Model uids reachable from the seed models along the edges, upstream and/or downstream."""
    by_id = {n["id"]: n for n in nodes}
    model_edges = set()
    for e in edges:
        a, b = by_id.get(e["from"]), by_id.get(e["to"])
        if a and b and a["model"] != b["model"]:
            model_edges.add((a["model"], b["model"]))
    keep = set(seed_models)
    grew = True
    while grew:
        grew = False
        for a, b in model_edges:
            if down and a in keep and b not in keep:
                keep.add(b); grew = True
            if up and b in keep and a not in keep:
                keep.add(a); grew = True
    return keep


def graph_for(s: Settings, src, dag_id: str | None, business_date: str, model: str | None = None, pipeline_id: str | None = None,
              focus: str | None = None, with_overlay: bool = True) -> dict:
    all_manifests = repo.lineage_manifests()
    if not all_manifests:
        return {"available": False, "reason": "no dbt manifest has been read yet (mount the artifacts, post one to /ingest/manifest, or run dbt compile)",
                "nodes": [], "edges": [], "focus": None, "stage_labels": STAGE_LABELS, "business_date": business_date}
    p = next((x for x in s.pipelines if x.id == pipeline_id or x.dag_id == pipeline_id), None) if pipeline_id else None
    wanted = {model.lower()} if model else ({m.lower() for m in p.staging} if p and p.staging else set())
    # the DAG's own manifest first, then any manifest that knows the models asked for (one dbt project may serve several DAGs)
    ordered = [m for m in all_manifests if m.get("dag_id") == dag_id] + [m for m in all_manifests if m.get("dag_id") != dag_id]
    man, nodes, edges, by_model_name = None, [], [], {}
    for cand in ordered:
        ns, es = repo.lineage_graph(cand["manifest_hash"])
        names = {}
        for n in ns:
            names.setdefault(str(n.get("model_name") or "").lower(), n["model"])
        for uid in cand.get("unresolved") or {}:          # a model with no resolvable columns still has a name
            names.setdefault(uid.split(".")[-1].lower(), uid)
        if man is None:
            man, nodes, edges, by_model_name = cand, ns, es, names
        if not wanted or wanted & set(names):
            man, nodes, edges, by_model_name = cand, ns, es, names
            break
    # ---- which models: the pipeline's staging models and everything they touch, or one model's neighbourhood, or all
    seeds = set()
    if model:
        seeds = {by_model_name.get(model.lower()) or model}
    elif p and p.staging:
        seeds = {by_model_name[m.lower()] for m in p.staging if m.lower() in by_model_name}
    keep_models = _closure(nodes, edges, seeds) if seeds else {n["model"] for n in nodes}
    nodes = [n for n in nodes if n["model"] in keep_models]
    sub_of = {m.get("uid"): m.get("sublayer") or "" for m in ((man or {}).get("models_by_name") or {}).values()}
    for n in nodes:
        n["sublayer"] = sub_of.get(n["model"], "")
    ids = {n["id"] for n in nodes}
    edges = [e for e in edges if e["from"] in ids and e["to"] in ids]
    # ---- the file columns in front of each RAW table, from the contracts
    contracts = {c["raw_table"].upper(): c for c in (src.registry.contracts() if src.registry.available else [])}
    raw_tables = {n["table"].upper() for n in nodes if n["stage"] == "STG1"}
    file_of_table = {}
    for t in raw_tables:
        c = contracts.get(t)
        if not c:
            continue
        file_of_table[t] = c["interface"]
        raw_cols = {n["column"].upper(): n for n in nodes if n["stage"] == "STG1" and n["table"].upper() == t}
        for col in c["columns"]:
            fid = f"SRC:{c['interface']}:{col}"
            nodes.append({"id": fid, "stage": "SRC", "table": c["interface"], "column": col, "model": f"file.{c['interface']}", "model_name": c["interface"], "resource_type": "file",
                          "required": False, "tests": [], "type": "text", "length": None, "status": "mapped"})
            if col in raw_cols:
                edges.append({"from": fid, "to": raw_cols[col]["id"], "kind": "direct", "label": "", "transform": "loaded as text, exactly as sent", "model": f"file.{c['interface']}"})
    summary = {"held_rows": 0, "held_columns": 0, "failing_tests": 0, "warning_tests": 0, "files_quarantined": 0, "files_absent": 0, "drift_columns": 0,
               "unresolved_models": [m for m in (man.get("unresolved") or {}) if m in keep_models]}
    if with_overlay:
        _overlay(s, src, dag_id, business_date, nodes, edges, file_of_table, contracts, summary)
    nodes.sort(key=lambda n: (ORDER.get(n["stage"], 9), n["table"], n["column"]))
    if not focus:
        bad = [n for n in nodes if n.get("bad")] or [n for n in nodes if (n.get("test") or {}).get("status") == "fail"] or [n for n in nodes if n.get("status") in ("quarantined", "absent", "missing_in_raw")]
        focus = bad[0]["id"] if bad else None
    fan_in = {}
    for e in edges:
        fan_in[e["to"]] = fan_in.get(e["to"], 0) + 1
    stats = {"chains": sum(1 for n in nodes if n["stage"] == "DWH"), "masters": len({n["table"] for n in nodes if n["stage"] == "SRC"}),
             "fan_in": sum(1 for v in fan_in.values() if v > 1), "targets": len({n["table"] for n in nodes if n["stage"] == "DWH"})}
    return {"available": True, "manifest_hash": man["manifest_hash"], "manifest_dag": man.get("dag_id"), "business_date": business_date, "stage_labels": STAGE_LABELS,
            "focus": focus, "nodes": nodes, "edges": edges, "stats": stats, "summary": summary,
            "models": sorted({n["model_name"] for n in nodes if n["resource_type"] in ("model", "source")})}


def _overlay(s, src, dag_id, bd, nodes, edges, file_of_table, contracts, summary):
    by_id = {n["id"]: n for n in nodes}
    # held rows: the staging model's reason codes name the required column that held each row
    staging = {}
    for n in nodes:
        if n["stage"] == "STG2" and n.get("required") and n["model_name"]:
            staging[n["model_name"]] = n["model"]
    if src.hub.available:
        for mname in staging:
            h = src.hub.held(mname, bd)
            if not h or not h.get("held_rows"):
                continue
            for reason in h.get("reasons") or []:
                for code in str(reason.get("code") or "").split(","):
                    code = code.strip().upper()
                    m = re.match(r"^(?:MISSING|NOT_IN_SET|NOT_FOUND|INVALID)_(.+)$", code)
                    if not m:
                        continue
                    col = m.group(1)
                    node = next((x for x in nodes if x["model_name"] == mname and x["column"].upper() == col), None)
                    if node is None:
                        continue
                    node["bad"] = int(node.get("bad") or 0) + int(reason.get("count") or 0)
                    node["reason"] = code
                    node["status"] = "held"
                    summary["held_rows"] += int(reason.get("count") or 0)
            summary["held_columns"] = sum(1 for n in nodes if n.get("bad"))
    # tests for the date, on the column they guard
    if dag_id:
        tests = repo.tests_for(dag_id, bd, None, 2000)
    else:
        tests = []
    for t in tests:
        mname, col = str(t.get("model_name") or "").lower(), str(t.get("column_name") or "").upper()
        if not mname or not col:
            continue
        node = next((x for x in nodes if str(x["model_name"]).lower() == mname and x["column"].upper() == col), None)
        if node is None:
            continue
        st = str(t.get("status") or "")
        prev = node.get("test") or {}
        if st in ("fail", "error") or (st == "warn" and prev.get("status") not in ("fail", "error")) or not prev:
            node["test"] = {"status": st, "name": t.get("test_name"), "failures": t.get("failures")}
        if st in ("fail", "error"):
            node["status"] = "failing" if node.get("status") != "held" else node["status"]
            summary["failing_tests"] += 1
        elif st == "warn":
            summary["warning_tests"] += 1
            if node.get("status") == "mapped":
                node["status"] = "warning"
    # the file behind each RAW table, for the date
    if src.control.available and file_of_table:
        reg = {r["file_name"]: r for r in src.control.registry(bd)}
        for t, iface in file_of_table.items():
            r = reg.get(iface)
            state = "absent" if r is None else ("quarantined" if r.get("status") == "QUARANTINED" else ("failed" if r.get("status") in ("FAILED",) else "loaded"))
            for n in nodes:
                if n["stage"] == "SRC" and n["table"] == iface:
                    n["file"] = {"status": r.get("status") if r else "ABSENT", "error_code": (r or {}).get("error_code"), "registry_id": (r or {}).get("file_registry_id"), "rows": (r or {}).get("raw_row_count")}
                    if state in ("absent", "quarantined", "failed") and n.get("status") == "mapped":
                        n["status"] = state
            if state == "quarantined":
                summary["files_quarantined"] += 1
            elif state == "absent":
                summary["files_absent"] += 1
        # drift: the contract against the RAW table
        from ..adapters import drift as schema_drift
        for t, iface in file_of_table.items():
            d = schema_drift(contracts[t], src.control.raw_columns(t))
            if not d:
                continue
            for col in d.get("missing_in_raw") or []:
                nid = f"STG1:{t}:{col}"
                if nid not in by_id:
                    nodes.append({"id": nid, "stage": "STG1", "table": t, "column": col, "model": f"source.{t}", "model_name": t, "resource_type": "source", "required": False, "tests": [],
                                  "type": None, "length": None, "status": "missing_in_raw", "drift": "in the contract, not in the table"})
                    by_id[nid] = nodes[-1]
                else:
                    by_id[nid]["status"] = "missing_in_raw"; by_id[nid]["drift"] = "in the contract, not in the table"
                summary["drift_columns"] += 1
            for col in d.get("extra_in_raw") or []:
                nid = f"STG1:{t}:{col}"
                if nid not in by_id:
                    nodes.append({"id": nid, "stage": "STG1", "table": t, "column": col, "model": f"source.{t}", "model_name": t, "resource_type": "source", "required": False, "tests": [],
                                  "type": None, "length": None, "status": "extra_in_raw", "drift": "in the table, not in the contract"})
                    by_id[nid] = nodes[-1]
                else:
                    by_id[nid]["status"] = "extra_in_raw"; by_id[nid]["drift"] = "in the table, not in the contract"
                summary["drift_columns"] += 1


def trace(graph: dict, node_id: str) -> dict:
    """Everything upstream and downstream of one column, with the file at the top when there is one."""
    up, down = {node_id}, {node_id}
    edges = graph.get("edges") or []
    grew = True
    while grew:
        grew = False
        for e in edges:
            if e["to"] in up and e["from"] not in up:
                up.add(e["from"]); grew = True
            if e["from"] in down and e["to"] not in down:
                down.add(e["to"]); grew = True
    by_id = {n["id"]: n for n in graph.get("nodes") or []}
    ups = [by_id[i] for i in up if i in by_id and i != node_id]
    downs = [by_id[i] for i in down if i in by_id and i != node_id]
    files = [n for n in ups if n["stage"] == "SRC"]
    return {"node": by_id.get(node_id), "upstream": sorted(ups, key=lambda n: ORDER.get(n["stage"], 9)), "downstream": sorted(downs, key=lambda n: ORDER.get(n["stage"], 9)),
            "files": [{"interface": n["table"], "column": n["column"], **(n.get("file") or {})} for n in files],
            "marts": sorted({n["table"] for n in downs if n["stage"] == "DWH"}),
            "path_edges": [e for e in edges if (e["from"] in up and e["to"] in up) or (e["from"] in down and e["to"] in down)],
            # how the column is derived: at each stage on the way up, the expression that produced the column there
            "derivation": [{"to": e["to"], "from": e["from"], "kind": e.get("kind"), "transform": e.get("transform") or "", "expression": e.get("expression") or "",
                            "stage": (by_id.get(e["to"]) or {}).get("stage"), "table": (by_id.get(e["to"]) or {}).get("table"), "column": (by_id.get(e["to"]) or {}).get("column")}
                           for e in sorted((x for x in edges if x["to"] in up and x["from"] in up), key=lambda x: -ORDER.get((by_id.get(x["to"]) or {}).get("stage"), 9))
                           if e.get("expression") or e.get("transform")]}
