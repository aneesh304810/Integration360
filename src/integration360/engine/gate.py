"""ENG-7 gate evaluator: the two arms that take a business date from PENDING to
TRIGGER. The event arm has two conditions, both required: every micro-batch up
to the boundary is LOADED, and the provider's end-of-day system event has been
received. The system event says the provider finished producing; it says
nothing about whether the hub finished consuming. The file arm is the recovery
route: expected active daily interfaces minus archived interfaces is empty.
This service only observes the gate; the one guarded UPDATE on DATE_CONTROL is
the hub's."""
from __future__ import annotations

from ..config import Settings


def evaluate(s: Settings, business_date: str, boxes: list[dict], system_events: list[dict], configs: list[dict], registry: list[dict],
             date_control: dict | None) -> dict:
    open_boxes = [b for b in boxes if b.get("status") not in ("CLOSED", "LOADED")]
    not_loaded = [b for b in boxes if b.get("status") != "LOADED"]
    eod = [e for e in system_events if e.get("name") == s.gate_system_event.upper()]
    arm_a = {"name": "event arm", "conditions": [
        {"what": "every micro-batch up to the boundary is LOADED", "met": bool(boxes) and not not_loaded, "boxes": len(boxes), "not_loaded": len(not_loaded), "open": len(open_boxes)},
        {"what": f"the {s.gate_system_event} system event has been received", "met": bool(eod), "received_at": (eod[0].get("received_at").isoformat() if eod and eod[0].get("received_at") else None)}]}
    arm_a["met"] = all(c["met"] for c in arm_a["conditions"])
    expected = sorted({str(c.get("file_name") or "").upper() for c in configs if str(c.get("delivery_frequency") or "DAILY").upper() == "DAILY" and int(c.get("is_active") or 1) == 1})
    archived = {str(r.get("file_name") or "").upper() for r in registry if str(r.get("status") or "").upper() == "ARCHIVED"}
    came = {str(r.get("file_name") or "").upper() for r in registry}
    expected = [i for i in expected if i not in s.optional_feeds or i in came]      # an optional feed is waited for only once it has arrived
    missing = [i for i in expected if i not in archived]
    arm_b = {"name": "file arm", "conditions": [{"what": "expected active DAILY interfaces minus ARCHIVED interfaces is empty", "met": bool(expected) and not missing,
                                                 "expected": len(expected), "archived": len(expected) - len(missing), "missing": missing[:10]}]}
    arm_b["met"] = all(c["met"] for c in arm_b["conditions"])
    dc = (date_control or {}).get("status")
    d = date_control or {}
    iso = lambda v: v.isoformat() if hasattr(v, "isoformat") else (str(v) if v else None)  # noqa: E731
    triggered = str(dc or "").upper() in ("TRIGGER", "TRIGGERED", "COMPLETE", "COMPLETED", "CLOSED", "TRANSFORMED", "TRANSFORM_FAILED") or bool(d.get("triggered_at")) or bool(d.get("completed_at"))
    return {"business_date": business_date, "date_control": dc, "triggered": triggered,
            "date_control_detail": {"status": dc, "sla_cutoff": iso(d.get("sla_cutoff")), "triggered_at": iso(d.get("triggered_at")), "completed_at": iso(d.get("completed_at")),
                                    "ingestion_run_id": d.get("ingestion_run_id"), "transformation_run_id": d.get("transformation_run_id")} if date_control else None,
            "satisfied": arm_a["met"] or arm_b["met"], "arms": [arm_a, arm_b],
            "system_events": [{"name": e.get("name"), "received_at": e.get("received_at").isoformat() if e.get("received_at") else None} for e in system_events]}
