"""ENG-15 downstream: did the rows that passed staging reach stage 2 and the target? The verdict, the day's reconciliation and
the week or month all ask here, so they cannot disagree.

merged   compared table by table, never as a sum over tables: a pipeline with one staging model against the fullest of its
         INT_* tables, one with several against the INT_ table of the same name (stg_account, INT_ACCOUNT). A table counted on
         its own date column (TABLE@COLUMN) carries no business date and is not compared.
landed   the target keeps current state and a load updates only the rows that changed, so landed is not expected to equal
         merged; nothing landed at all, with rows passed, is what is flagged.
A table that could not be read is `unchecked`: it is reported, and it neither fails nor passes the date."""
from __future__ import annotations


def _table(spec: str) -> str:
    return str(spec).partition("@")[0].strip().upper()


def _stem(name: str) -> str:
    n = _table(name).split(".")[-1]
    return n[4:] if n[:4] in ("STG_", "INT_") else n


def _some(names: list[str]) -> str:
    return ", ".join(names[:3]) + (f" and {len(names) - 3} more" if len(names) > 3 else "")


def check(p, passed: dict[str, int | None], merged: dict[str, int | None], landed: dict[str, int | None]) -> dict:
    """passed: {staging model: rows not held}; merged, landed: {TABLE: rows, or None when unread}. {'issues': [...], 'unchecked': [...]}."""
    got = {str(m).lower(): int(v) for m, v in passed.items() if v is not None}
    models = [m for m in p.staging if got.get(m.lower(), 0) > 0]
    issues, unchecked = [], []
    if not models:
        return {"issues": issues, "unchecked": unchecked}
    total = sum(got[m.lower()] for m in models)

    def short(model: str, n: int, table: str, rows: int):
        issues.append({"stage": "merged", "model": model, "table": table, "passed": n, "rows": rows,
                       "text": f"{n - rows} row{'s' if n - rows != 1 else ''} not merged: {model} passed {n}, {table} has {rows}"})

    dated = [_table(t) for t in p.intermediate if "@" not in str(t)]
    read = {t: int(merged[t]) for t in dated if merged.get(t) is not None}
    unchecked += [{"stage": "merged", "table": t} for t in dated if t not in read]
    if read and not any(read.values()):
        issues.append({"stage": "merged", "model": None, "table": _some(list(read)), "passed": total, "rows": 0, "text": f"nothing merged into {_some(list(read))}: {total} rows passed staging"})
    elif len(p.staging) == 1 and len(read) == len(dated) and read:        # an unread table might be the one that holds them
        best = max(read, key=read.get)
        if read[best] < total:
            short(models[0], total, best, read[best])
    elif len(p.staging) > 1:
        by_stem = {_stem(t): t for t in read}
        for m in models:
            t = by_stem.get(_stem(m))
            if t and read[t] < got[m.lower()]:
                short(m, got[m.lower()], t, read[t])

    marts = [_table(t) for t in p.marts]
    seen = {t: int(landed[t]) for t in marts if landed.get(t) is not None}
    unchecked += [{"stage": "landed", "table": t} for t in marts if t not in seen]
    if seen and len(seen) == len(marts) and not any(seen.values()):
        issues.append({"stage": "landed", "model": None, "table": _some(marts), "passed": total, "rows": 0, "text": f"nothing landed in {_some(marts)}: {total} rows passed staging"})
    return {"issues": issues, "unchecked": unchecked}


def built(ctx: dict) -> bool:
    """The transformation for the date has succeeded, so its tables can be judged."""
    p = ctx["pipeline"]
    own = p.transformation_dag_id and p.transformation_dag_id != p.dag_id
    runs = [ctx.get("dbt_run"), ctx.get("transformation_run") if own else ctx.get("run")]
    return any(r and r.get("state") == "success" for r in runs)


def for_date(ctx: dict, past_due: bool) -> dict | None:
    """The check on one correlated date; None while the transformation has neither succeeded nor run out of time.
    ctx['staging'] holds every staging model's counts; ctx['held'], which may name only the models with held rows, stands in."""
    if ctx["pipeline"].channel != "file" or not (past_due or built(ctx)):
        return None
    st = ctx.get("staging") if ctx.get("staging") is not None else ctx.get("held") or []
    passed = {str(h.get("model") or ""): (int(h["total_rows"]) - int(h.get("held_rows") or 0)) if h.get("total_rows") is not None else None for h in st}
    rows = lambda items: {str(m.get("table") or "").upper(): m.get("rows") for m in items or []}  # noqa: E731
    return check(ctx["pipeline"], passed, rows(ctx.get("intermediate")), rows(ctx.get("marts")))
