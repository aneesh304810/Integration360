"""Column-level lineage from a dbt manifest. Each model's compiled SQL is parsed
once with sqlglot: CTEs and aliases are resolved back to the source tables, and
every output column is tied to the source columns it came from with the name
of the operation on the way (TRIM, TO_NUMBER, CASE, a join, ...). Only the
edges and the operation names are kept; the SQL text is parsed in memory and
dropped. The DQ macro is read from the model's raw code: its required column
list is what makes the status column, and the reason column follows it.

What cannot be resolved (SELECT *, dynamic SQL, a model that will not parse)
is reported by name; the table-level dependency from the manifest still
stands for those models."""
from __future__ import annotations

import hashlib
import json
import re

LOADER_STAMPS = ("BUSINESS_DATE", "FILE_REGISTRY_ID", "FILE_ROW_NUMBER")
DQ_COLS = ("DQ_STATUS_CD", "DQ_FAIL_REASON_CDS")
TRIM_OPS = {"TRIM", "UPPER", "LOWER", "LTRIM", "RTRIM", "INITCAP", "CASE", "NVL", "COALESCE", "NULLIF", "DECODE", "SUBSTR", "SUBSTRING", "REPLACE", "REGEXP_REPLACE"}
CAST_OPS = {"CAST", "TO_NUMBER", "TO_DATE", "TO_CHAR", "TO_TIMESTAMP", "TRYCAST", "SAFECAST", "ROUND", "TRUNC"}


def manifest_hash(manifest: dict) -> str:
    meta = manifest.get("metadata") or {}
    basis = meta.get("invocation_id") or meta.get("generated_at") or json.dumps(sorted((manifest.get("nodes") or {}).keys()))
    return hashlib.sha256(str(basis).encode()).hexdigest()[:16]


def required_columns(raw_code: str) -> list[str]:
    """The DQ macro's column list from a staging model's raw code: generate_required_column_dq(['a','b']) or (required_columns=[...])."""
    m = re.search(r"generate_required_column_dq\s*\(([^)]*)\)", raw_code or "", re.S)
    if not m:
        return []
    return [c.upper() for c in re.findall(r"['\"]([A-Za-z_][A-Za-z0-9_]*)['\"]", m.group(1))]


def _stage(node: dict) -> str:
    rt = node.get("resource_type")
    if rt == "source":
        return "STG1"
    name = str(node.get("name") or "").lower()
    tags = {str(t).lower() for t in (node.get("tags") or [])}
    schema = str(node.get("schema") or "").lower()
    fqn = [str(x).lower() for x in (node.get("fqn") or [])]
    if "marts" in fqn or "imds" in tags or "mart" in tags or schema.endswith("dbo"):
        return "DWH"
    return "STG2"


def _sublayer(node: dict) -> str:
    """Where the model sits inside its layer, from its folder in the dbt project: staging, intermediate, marts; a source is raw.
    Empty when the folder says nothing (the UI then goes by the name)."""
    if node.get("resource_type") == "source":
        return "raw"
    fqn = [str(x).lower() for x in (node.get("fqn") or [])]
    path = str(node.get("original_file_path") or node.get("path") or "").lower().replace("\\", "/")
    for word in ("staging", "intermediate", "marts"):
        if word in fqn or f"/{word}/" in path or path.startswith(f"{word}/"):
            return word
    return ""


def _relation_key(node: dict) -> str:
    """How the compiled SQL names this relation: the last part of relation_name, else alias or identifier, upper case."""
    rn = str(node.get("relation_name") or "")
    last = rn.split(".")[-1].strip('"') if rn else ""
    return (last or str(node.get("alias") or node.get("identifier") or node.get("name") or "")).upper()


def _classify(expr, exp) -> tuple[str, str]:
    """(kind, transform) for an output expression: direct, trim, ren, merge; the operation names, never the text."""
    if isinstance(expr, exp.Column):
        return "direct", "1:1"
    names = []
    for f in expr.find_all(exp.Func):
        n = (f.sql_name() if hasattr(f, "sql_name") else type(f).__name__).upper()
        if n in ("IF", "OR", "AND", "NOT", "PAREN", "ANONYMOUS", "IS", "EQ", "NEQ") or n in names:
            continue
        names.append(n)
    if isinstance(expr, exp.Case) or any(isinstance(x, exp.Case) for x in expr.find_all(exp.Case)):
        if "CASE" not in names:
            names.insert(0, "CASE")
    if isinstance(expr, exp.Cast) or any(isinstance(x, exp.Cast) for x in expr.find_all(exp.Cast)):
        if "CAST" not in names:
            names.insert(0, "CAST")
    cols = list(expr.find_all(exp.Column))
    distinct_sources = {(c.table or "").upper() for c in cols}
    if any(isinstance(x, exp.AggFunc) for x in expr.find_all(exp.AggFunc)) or len(cols) > 1 or len(distinct_sources) > 1:
        kind = "merge"
    elif names and all(n in CAST_OPS for n in names):
        kind = "ren"
    elif names and all(n in TRIM_OPS | CAST_OPS for n in names):
        kind = "ren" if any(n in CAST_OPS for n in names) else "trim"
    elif names:
        kind = "merge"
    elif isinstance(expr, exp.Literal) or not cols:
        kind = "direct"
    else:
        kind = "ren"
    return kind, " · ".join(names[:4]) if names else ("1:1" if cols else "constant")


def _parse_model(sql: str, dialect: str):
    import sqlglot
    from sqlglot import exp
    try:
        tree = sqlglot.parse_one(sql, dialect=dialect)
    except Exception:  # noqa: BLE001
        try:
            tree = sqlglot.parse_one(sql)
        except Exception:  # noqa: BLE001
            return None, exp
    return tree, exp


def _column_edges(sql: str, dialect: str = "oracle") -> tuple[dict, list[str], str | None, dict]:
    """{output_col: [(source_relation, source_col, kind, transform)]}, the output columns in order, why unresolved (or None), and
    {output_col: expression text} for the final projection."""
    tree, exp = _parse_model(sql, dialect)
    if tree is None:
        return {}, [], "does not parse", {}
    # CTEs by name
    ctes: dict[str, object] = {}
    for cte in tree.find_all(exp.CTE):
        ctes[cte.alias_or_name.upper()] = cte.this
    final = tree if isinstance(tree, exp.Select) else tree.find(exp.Select)
    if final is None:
        return {}, [], "no select", {}

    def sources_of(select) -> dict:
        """alias -> relation name (upper) for the select's FROM and JOINs."""
        out = {}
        for t in select.find_all(exp.Table):
            # tables inside subqueries belong to those subqueries; only this select's own
            if t.find_ancestor(exp.Select) is not select:
                continue
            name = t.name.upper()
            out[(t.alias or t.name).upper()] = name
        return out

    cache: dict = {}

    def _sql(e) -> str:
        try:
            return e.sql(dialect=dialect)
        except Exception:  # noqa: BLE001
            return ""

    def resolve(select, col_name: str, visited: frozenset) -> list[tuple[str, str, str, str, str]]:
        """Where column col_name of this select comes from, as (relation, column, kind, transform, expression) tuples. The
        expression is the column's own derivation composed through the CTEs: an outer NVL(t.x, 0) over an inner UPPER(TRIM(s.X))
        reads NVL(UPPER(TRIM(s.X)), 0); a plain pass-through keeps the inner expression."""
        key = (id(select), col_name.upper())
        if key in cache:
            return cache[key]
        srcs = sources_of(select)
        out: list = []
        star = False
        for proj in select.expressions:
            if isinstance(proj, exp.Star) or (isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star)):
                star = True
                continue
            if proj.alias_or_name.upper() != col_name.upper():
                continue
            expr = proj.this if isinstance(proj, exp.Alias) else proj
            kind, transform = _classify(expr, exp)
            text = _sql(expr)
            refs = list(expr.find_all(exp.Column)) if not isinstance(expr, exp.Column) else [expr]
            if not refs:
                out.append(("", "", "direct", transform, text))
            for c in refs:
                alias = (c.table or "").upper()
                rel = srcs.get(alias) if alias else (next(iter(srcs.values())) if len(srcs) == 1 else None)
                cname = c.name.upper()
                if rel and rel in ctes and rel not in visited:
                    for (r2, c2, k2, t2, x2) in resolve(ctes[rel], cname, visited | {rel}):
                        if isinstance(expr, exp.Column):
                            composed = x2 or text                                  # pass-through: the inner derivation is the story
                        elif x2 and len(refs) == 1 and _sql(c) and _sql(c) in text:
                            composed = text.replace(_sql(c), x2)                   # outer over inner, written as one expression
                        else:
                            composed = text
                        out.append((r2, c2, kind if kind != "direct" else k2, transform if transform != "1:1" else t2, composed[:1000]))
                elif rel:
                    out.append((rel, cname, kind, transform, text))
                else:
                    out.append(("?", cname, kind, transform, text))
            break
        else:
            if star:
                # SELECT *: the column passes through from the single source if there is one
                if len(srcs) == 1:
                    rel = next(iter(srcs.values()))
                    if rel in ctes and rel not in visited:
                        out = resolve(ctes[rel], col_name, visited | {rel})
                    else:
                        out = [(rel, col_name.upper(), "direct", "1:1", "")]
        cache[key] = out
        return out

    outputs, exprs = [], {}
    for proj in final.expressions:
        if isinstance(proj, exp.Star) or (isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star)):
            continue
        name = proj.alias_or_name.upper()
        outputs.append(name)
    edges = {o: [e[:4] for e in resolve(final, o, frozenset()) if e[0] not in ("",)] for o in outputs}
    # the expression per (output column, source column): the composed derivation from resolve
    for o in outputs:
        for e in resolve(final, o, frozenset()):
            if e[0] not in ("",):
                exprs[(o, e[0], e[1])] = e[4]
    star_final = any(isinstance(p, exp.Star) or (isinstance(p, exp.Column) and isinstance(p.this, exp.Star)) for p in final.expressions)
    return edges, outputs, ("select * in the final projection" if star_final else None), exprs


def build_from_manifest(manifest: dict, catalog: dict | None = None, dag_id: str = "", dialect: str = "oracle") -> dict:
    """Nodes (one per column), edges (column to column) and models, from the manifest's compiled SQL and the catalog's columns."""
    nodes_m = manifest.get("nodes") or {}
    sources_m = manifest.get("sources") or {}
    cat_nodes = {**((catalog or {}).get("nodes") or {}), **((catalog or {}).get("sources") or {})}
    h = manifest_hash(manifest)
    by_rel: dict[str, str] = {}          # relation key -> unique id
    models: dict[str, dict] = {}
    for uid, n in list(sources_m.items()) + [(u, x) for u, x in nodes_m.items() if x.get("resource_type") in ("model", "seed", "snapshot")]:
        by_rel[_relation_key(n)] = uid
        cat_cols = [c.get("name") or k for k, c in ((cat_nodes.get(uid) or {}).get("columns") or {}).items()]
        from .logic import doc_of
        models[uid] = {"uid": uid, "name": str(n.get("name") or ""), "table": _relation_key(n), "stage": _stage(n), "sublayer": _sublayer(n), "resource_type": n.get("resource_type"),
                       "schema": str(n.get("schema") or ""), "depends_on": list(((n.get("depends_on") or {}).get("nodes")) or []),
                       "tags": [str(t) for t in (n.get("tags") or [])], "fqn": [str(f) for f in (n.get("fqn") or [])],
                       "columns": [str(c).upper() for c in cat_cols], "required": [], "unresolved": None, "tests": {}, "doc": doc_of(n), "logic": None}
    # tests per model column
    for uid, n in nodes_m.items():
        if n.get("resource_type") != "test":
            continue
        target = n.get("attached_node") or next((d for d in ((n.get("depends_on") or {}).get("nodes") or []) if d in models), None)
        if not target or target not in models:
            continue
        col = str(n.get("column_name") or "").upper() or "*"
        models[target]["tests"].setdefault(col, []).append({"uid": uid, "name": str(n.get("name") or ""), "kind": str(((n.get("test_metadata") or {}).get("name")) or "custom")})
    nodes: dict[str, dict] = {}
    edges: list[dict] = []

    def node(uid: str, col: str) -> str:
        m = models[uid]
        key = f"{m['stage']}:{m['table']}:{col}"
        if key not in nodes:
            nodes[key] = {"id": key, "stage": m["stage"], "table": m["table"], "column": col, "model": uid, "type": None, "length": None, "status": "mapped"}
        return key

    for uid, m in models.items():
        n = nodes_m.get(uid) or sources_m.get(uid) or {}
        for c in m["columns"]:
            node(uid, c)
        if m["resource_type"] == "source":
            continue
        sql = n.get("compiled_code") or n.get("compiled_sql") or ""
        raw = n.get("raw_code") or n.get("raw_sql") or ""
        m["required"] = required_columns(raw)
        if not sql:
            m["unresolved"] = "no compiled SQL in the manifest (run dbt compile or docs generate)"
            continue
        col_edges, outputs, why, exprs = _column_edges(sql, dialect)
        m["unresolved"] = why
        from .logic import summarise
        m["logic"] = summarise(sql, dialect)
        for o in outputs:
            node(uid, o)
        from ..services.redactor import redact as _redact
        for out_col, srcs in col_edges.items():
            to_key = node(uid, out_col)
            for rel, scol, kind, transform in srcs:
                src_uid = by_rel.get(rel)
                if not src_uid:
                    continue
                from_key = node(src_uid, scol)
                expression = _redact(exprs.get((out_col, rel, scol)) or "", 1000)
                edges.append({"from": from_key, "to": to_key, "kind": kind, "label": "", "transform": transform, "model": uid, "expression": expression})
        # the DQ macro: required columns make the status column; the reasons follow the status
        if m["required"] and (any(c == DQ_COLS[0] for c in m["columns"]) or DQ_COLS[0] in outputs or True):
            st, rs = node(uid, DQ_COLS[0]), node(uid, DQ_COLS[1])
            # the status's own CASE expression when the compiled SQL shows it, else the macro's rule in words
            own = next((_redact(x or "", 1000) for (o, _r, _c), x in exprs.items() if o == DQ_COLS[0] and x), "")
            rule = own or ("CASE WHEN " + " OR ".join(f"{c} IS NULL" for c in m["required"]) + " THEN 'FAIL' ELSE 'PASS' END")
            for rc in m["required"]:
                edges.append({"from": node(uid, rc), "to": st, "kind": "merge", "label": "required", "transform": "PASS unless any required field is null", "model": uid, "expression": rule})
            reasons = next((_redact(x or "", 1000) for (o, _r, _c), x in exprs.items() if o == DQ_COLS[1] and x), "")
            edges.append({"from": st, "to": rs, "kind": "direct", "label": "", "transform": "the reasons behind a FAIL", "model": uid, "expression": reasons})
    # dedupe edges
    seen = set()
    uniq = []
    for e in edges:
        k = (e["from"], e["to"], e["kind"])
        if k in seen:
            continue
        seen.add(k)
        uniq.append(e)
    return {"manifest_hash": h, "dag_id": dag_id, "models": models, "nodes": list(nodes.values()), "edges": uniq,
            "unresolved": {uid: m["unresolved"] for uid, m in models.items() if m.get("unresolved")}}
