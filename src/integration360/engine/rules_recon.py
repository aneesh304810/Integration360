"""Transformation rules reconciled for a date: every column a model derives, the rule it applies (the column's own expression
from the compiled dbt model), what guards it (the dbt test on that column and its result for the date, the rows held on it),
and the rows that went in and came out of the model's stage. A rule is judged proven when a test guards it and passed, failing
when the test failed, held when rows were held on the column, warned when the test warned, and unguarded when nothing checks it.
Rule text comes from the manifest, counts from the registry, stage 2 and the marts, results from the stored test rows."""
from __future__ import annotations

from ..lineage.graph import graph_for
from ..services.correlation import correlate
from ..store import repo
from .reconciler import reconcile

STAGE_WORD = {"STG2": "staging and intermediate", "DWH": "marts"}


def _own_models(p, g: dict) -> set | None:
    """The models whose rules belong to this pipeline: the staging, intermediate and mart models it declares, plus any mart fed
    straight from one of those. The lineage closure is not used here: in a joined project it reaches the whole dbt project from
    one staging model, and every pipeline would then show the same wall of rules. None when the pipeline declares nothing."""
    declared = {str(m).lower() for m in (tuple(p.staging) + tuple(p.intermediate) + tuple(p.marts))}
    declared |= {d.split(".")[-1] for d in list(declared)}
    if not declared:
        return None
    by_id = {n["id"]: n for n in g["nodes"]}
    name_of = lambda n: (n.get("model_name") or n["table"] or "").lower()
    own = {name_of(n) for n in g["nodes"] if name_of(n) in declared or (n["table"] or "").lower() in declared}
    for e in g["edges"]:
        a, b = by_id.get(e["from"]), by_id.get(e["to"])
        if a and b and b["stage"] == "DWH" and name_of(a) in own and b.get("resource_type") in ("model", None):
            own.add(name_of(b))
    return own


def rules_for(s, src, bd: str, dag_id: str | None = None) -> dict:
    runs, tasks, tests = repo.recent(3)
    registry = src.control.registry(bd) if src.control.available else []
    held_all = []
    pipes = [p for p in s.pipelines if (not dag_id or p.dag_id == dag_id or p.id == dag_id) and p.channel == "file" and (p.staging or p.intermediate or p.marts)]
    if src.hub.available:
        for p in pipes:
            for m in p.staging:
                held_all.append(src.hub.held(m, bd))
    out = []
    for p in pipes:
        g = graph_for(s, src, p.dag_id, bd, pipeline_id=p.id, with_overlay=True)
        inter = src.intermediate.counts(p.intermediate, bd) if p.intermediate and src.intermediate.available else None
        marts = src.target.counts(p.marts, bd) if p.marts and src.target.available else None
        ctx = correlate(p, bd, runs=runs, tasks=tasks, tests=tests, registry=registry, held=held_all, intermediate=inter, marts=marts, settings=s)
        recon = reconcile(ctx)
        flow = {k: sum(int(r.get(k) or 0) for r in recon if r.get(k) is not None) for k in ("promised", "loaded", "staged", "held", "passed", "merged", "landed")}
        entry = {"pipeline_id": p.id, "dag_id": p.dag_id, "name": p.name, "business_date": bd, "flow": flow, "interfaces": [r.get("interface") for r in recon],
                 "manifest": g.get("manifest_hash"), "available": bool(g.get("available")), "reason": g.get("reason"), "models": []}
        if g.get("available"):
            by_id = {n["id"]: n for n in g["nodes"]}
            incoming: dict[str, list] = {}
            for e in g["edges"]:
                incoming.setdefault(e["to"], []).append(e)
            own = _own_models(p, g)
            models: dict[str, dict] = {}
            for n in g["nodes"]:
                if n["stage"] not in ("STG2", "DWH") or n.get("resource_type") not in ("model", None):
                    continue
                if own is not None and (n.get("model_name") or n["table"] or "").lower() not in own:
                    continue
                ins = incoming.get(n["id"]) or []
                if not ins:
                    continue
                expr = next((e.get("expression") for e in ins if e.get("expression")), "")
                transform = next((e.get("transform") for e in ins if e.get("transform") and e.get("transform") != "1:1"), "")
                sources = sorted({f"{by_id[e['from']]['table']}.{by_id[e['from']]['column']}" for e in ins if e["from"] in by_id})
                test = n.get("test")
                bad = int(n.get("bad") or 0)
                if bad:
                    verdict = "held"
                elif test and test.get("status") in ("fail", "error", "failed"):
                    verdict = "failing"
                elif test and test.get("status") == "warn":
                    verdict = "warned"
                elif test:
                    verdict = "proven"
                elif n.get("required"):
                    verdict = "required"
                else:
                    verdict = "unguarded"
                m = models.setdefault(n["model_name"] or n["table"], {"model": n["model_name"] or n["table"], "table": n["table"], "stage": n["stage"], "stage_word": STAGE_WORD.get(n["stage"], n["stage"]), "rules": []})
                m["rules"].append({"column": n["column"], "rule": expr or transform or "copied as is", "transform": transform, "from": sources, "kind": ins[0].get("kind"),
                                   "test": test, "held": bad, "reason": n.get("reason"), "required": bool(n.get("required")), "verdict": verdict})
            for m in models.values():
                vs = [r["verdict"] for r in m["rules"]]
                m["counts"] = {k: vs.count(k) for k in ("proven", "failing", "warned", "held", "required", "unguarded")}
                m["rules"].sort(key=lambda r: ({"held": 0, "failing": 1, "warned": 2, "required": 3, "unguarded": 4, "proven": 5}[r["verdict"]], r["column"]))
            entry["models"] = sorted(models.values(), key=lambda m: ({"STG2": 0, "DWH": 1}.get(m["stage"], 2), m["model"]))
            entry["summary"] = {k: sum(m["counts"][k] for m in entry["models"]) for k in ("proven", "failing", "warned", "held", "required", "unguarded")}
            entry["summary"]["rules"] = sum(len(m["rules"]) for m in entry["models"])
        out.append(entry)
    return {"business_date": bd, "pipelines": out}
