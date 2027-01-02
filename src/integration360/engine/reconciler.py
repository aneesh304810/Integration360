"""ENG-3 cross_channel_reconciler: promised against loaded against passed, per
interface and date. Promised is the trailer count the loader recorded, loaded is
RAW_ROW_COUNT, passed is the staging rows that are not held, merged is what stage 2's
INT_* tables hold for the date (the staging connection; a merge carries the passed rows
forward, so merged below passed is rows the merge dropped), landed is what the target
marts hold for the date (the target connection). A gap anywhere is a
number on the page, not a surprise. The outbound side: rows sent against rows
accepted and rejected as the provider reported them."""
from __future__ import annotations


from .expectations import expected_interfaces


def reconcile(ctx: dict) -> list[dict]:
    p = ctx["pipeline"]
    out = []
    held_by_model = {str(h.get("model") or "").lower(): h for h in ctx.get("held") or []}
    mart_counts = [m.get("rows") for m in ctx.get("marts") or [] if m.get("rows") is not None]
    landed = sum(int(x) for x in mart_counts) if mart_counts else None
    mart_totals = [m.get("total") for m in ctx.get("marts") or [] if m.get("total") is not None]
    target_total = sum(int(x) for x in mart_totals) if mart_totals else None
    int_counts = [m.get("rows") for m in ctx.get("intermediate") or [] if m.get("rows") is not None]
    merged = sum(int(x) for x in int_counts) if int_counts else None
    for r in ctx.get("registry") or []:
        promised, loaded = r.get("trailer_row_count"), r.get("raw_row_count")
        held = sum(int(h.get("held_rows") or 0) for h in held_by_model.values())
        staged = sum(int(h.get("total_rows") or 0) for h in held_by_model.values()) or None
        row = {"interface": r.get("file_name"), "status": r.get("status"), "promised": promised, "loaded": loaded, "staged": staged,
               "held": held if held_by_model else None, "passed": (staged - held) if staged is not None else None, "merged": merged, "landed": landed, "target_total": target_total,
               "load_gap": (int(promised) - int(loaded)) if promised is not None and loaded is not None else None, "ok": None}
        row["ok"] = (row["load_gap"] == 0) if row["load_gap"] is not None else (r.get("status") == "ARCHIVED")
        out.append(row)
    # the interfaces the pipeline expects that have no registry row yet: named, so "waiting" says for what
    if p.channel == "file":
        seen = {str(r.get("file_name") or "").upper() for r in ctx.get("registry") or []}
        for i in expected_interfaces(p, ctx.get("configs") or [], seen):
            if i not in seen:
                out.append({"interface": i, "status": "NOT ARRIVED", "promised": None, "loaded": None, "staged": None, "held": None, "passed": None,
                            "merged": None, "landed": None, "target_total": None, "load_gap": None, "ok": None})
    for x in ctx.get("submissions") or []:
        sent, acc, rej = x.get("rows_sent"), x.get("accepted"), x.get("rejected")
        gap = (int(sent) - int(acc or 0) - int(rej or 0)) if sent is not None and (acc is not None or rej is not None) else None
        out.append({"interface": f"{p.loader or 'submission'} {x.get('submission_id')}", "status": x.get("current_status"), "promised": sent, "loaded": acc,
                    "staged": None, "held": rej, "passed": acc, "load_gap": gap, "ok": (gap == 0) if gap is not None else x.get("terminal")})
    return out
