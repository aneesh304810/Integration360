"""What a model does, read from its compiled SQL as a structure rather than shown as SQL: the relations it reads, the joins and
their conditions, the filters, the grouping, the set operations, the CTEs it passes through. Every fragment goes through the
redactor; the SQL itself is parsed and dropped, which keeps the rule that no model's whole SQL is stored."""
from __future__ import annotations

from ..services.redactor import redact


def _arg(e, name: str):
    """sqlglot renamed the from/with arguments across versions."""
    v = e.args.get(name)
    return v if v is not None else e.args.get(name + "_")


def _sql(e, dialect: str) -> str:
    """The fragment with every literal masked: the shape of a rule, never a data value."""
    try:
        from sqlglot import exp
        masked = e.copy()
        for lit in list(masked.find_all(exp.Literal)):
            lit.replace(exp.Placeholder())
        return masked.sql(dialect=dialect)
    except Exception:  # noqa: BLE001
        return ""


def summarise(sql: str, dialect: str = "oracle", limit: int = 400) -> dict | None:
    """{reads: [{relation, alias}], joins: [{kind, relation, on}], filters: [...], group_by: [...], having: [...], distinct, unions,
    ctes: [name], window: n, aggregates: [...]} for the final SELECT, with each CTE's own reads folded into `ctes`."""
    if not sql:
        return None
    try:
        import sqlglot
        from sqlglot import exp
        try:
            tree = sqlglot.parse_one(sql, dialect=dialect)
        except Exception:  # noqa: BLE001
            tree = sqlglot.parse_one(sql)
    except Exception:  # noqa: BLE001
        return None
    cte_names = [c.alias_or_name for c in tree.find_all(exp.CTE)]
    final = tree if isinstance(tree, exp.Select) else tree.find(exp.Select)
    unions = sum(1 for _ in tree.find_all(exp.Union))
    if final is None:
        return {"reads": [], "joins": [], "filters": [], "group_by": [], "having": [], "distinct": False, "unions": unions, "ctes": cte_names, "window": 0, "aggregates": []}

    def rel(t) -> dict:
        name = t.name
        return {"relation": (f"{t.db}." if t.db else "") + name, "alias": (t.alias or "") if t.alias != name else "", "cte": name in cte_names or name.upper() in {c.upper() for c in cte_names}}

    def own(select, node) -> bool:
        return node.find_ancestor(exp.Select) is select

    reads, joins = [], []
    frm = _arg(final, "from")
    if frm is not None:
        for t in frm.find_all(exp.Table):
            if own(final, t):
                reads.append(rel(t))
    for j in final.args.get("joins") or []:
        t = j.find(exp.Table)
        if t is None:
            sub = j.find(exp.Subquery)
            r = {"relation": "(subquery)", "alias": (sub.alias if sub is not None else "") or "", "cte": False}
        else:
            r = rel(t)
        reads.append(r)
        on = j.args.get("on")
        joins.append({"kind": (j.side or "") + (" " + j.kind if j.kind else "") or "INNER", "relation": r["relation"], "alias": r["alias"], "on": redact(_sql(on, dialect), limit) if on is not None else ""})
    where = _arg(final, "where")
    filters = []
    if where is not None:
        cond = where.this
        parts = list(cond.flatten()) if isinstance(cond, exp.And) else [cond]
        filters = [redact(_sql(p, dialect), limit) for p in parts]
    group = final.args.get("group")
    group_by = [redact(_sql(g, dialect), 120) for g in (group.expressions if group is not None else [])]
    having = final.args.get("having")
    having_l = [redact(_sql(having.this, dialect), limit)] if having is not None else []
    distinct = final.args.get("distinct") is not None
    window = sum(1 for _ in final.find_all(exp.Window) if own(final, _))
    aggs = sorted({type(a).__name__.upper() for a in final.find_all(exp.AggFunc) if own(final, a)})
    qualify = final.args.get("qualify")
    out = {"reads": reads, "joins": joins, "filters": filters, "group_by": group_by, "having": having_l, "distinct": distinct, "unions": unions, "ctes": cte_names,
           "window": window, "aggregates": aggs, "qualify": redact(_sql(qualify.this, dialect), limit) if qualify is not None else ""}
    # each CTE: what it reads and filters on, briefly
    cte_summ = []
    for c in tree.find_all(exp.CTE):
        sel = c.this if isinstance(c.this, exp.Select) else c.this.find(exp.Select) if c.this is not None else None
        if sel is None:
            continue
        rs = [rel(t)["relation"] for t in (_arg(sel, "from").find_all(exp.Table) if _arg(sel, "from") is not None else []) if own(sel, t)]
        rs += [rel(t)["relation"] for j in (sel.args.get("joins") or []) for t in j.find_all(exp.Table)]
        w = _arg(sel, "where")
        cte_summ.append({"name": c.alias_or_name, "reads": rs, "filters": [redact(_sql(p, dialect), 160) for p in (list(w.this.flatten()) if w is not None and isinstance(w.this, exp.And) else ([w.this] if w is not None else []))],
                         "joins": len(sel.args.get("joins") or []), "aggregates": sorted({type(a).__name__.upper() for a in sel.find_all(exp.AggFunc) if own(sel, a)})})
    out["cte_detail"] = cte_summ
    return out


def doc_of(node: dict) -> dict:
    """The model's own documentation from the manifest (what the YAML said): description, materialization, unique key, meta, and
    each documented column with its description and declared type."""
    cfg = node.get("config") or {}
    cols = {}
    for name, c in (node.get("columns") or {}).items():
        cols[str((c or {}).get("name") or name).upper()] = {"description": redact(str((c or {}).get("description") or ""), 600), "data_type": (c or {}).get("data_type"),
                                                             "meta": {k: str(v)[:80] for k, v in ((c or {}).get("meta") or {}).items()}}
    uk = cfg.get("unique_key") if cfg.get("unique_key") is not None else node.get("unique_key")
    return {"description": redact(str(node.get("description") or ""), 1200), "materialized": str(cfg.get("materialized") or ""), "incremental_strategy": str(cfg.get("incremental_strategy") or ""),
            "unique_key": [str(x) for x in uk] if isinstance(uk, (list, tuple)) else ([str(uk)] if uk else []), "meta": {k: str(v)[:120] for k, v in (node.get("meta") or {}).items()},
            "columns_doc": cols, "path": str(node.get("original_file_path") or node.get("path") or ""), "package": str(node.get("package_name") or "")}
