"""ENG-6 alert_evaluator and the dispatcher. Rules: a red verdict, a gap, a
divergence, a schema drift. Each raises once per key and clears when the
condition goes; the log keeps the history. Dispatch is a log line and, when
I360_ALERT_WEBHOOK is set, one POST with the same fields and nothing more.
Blocked in the design for want of an owner for the egress; the evaluator and
the log work regardless."""
from __future__ import annotations

import json
import logging

import httpx

from ..config import settings
from ..store import repo

log = logging.getLogger("integration360.alerts")


def dispatch(alert: dict) -> str:
    log.warning("ALERT %s %s %s: %s", alert.get("kind"), alert.get("dag_id"), alert.get("business_date"), alert.get("message"))
    hook = settings().alert_webhook
    if not hook:
        return "log"
    try:
        httpx.post(hook, content=json.dumps({k: alert.get(k) for k in ("kind", "dag_id", "business_date", "severity", "message")}, default=str),
                   headers={"Content-Type": "application/json"}, timeout=5)
        return "webhook"
    except Exception as e:  # noqa: BLE001
        log.warning("alert webhook failed: %s", type(e).__name__)
        return "log"


def evaluate(verdicts: list[dict], gaps: list[dict], divergences: list[dict], drifts: list[dict]) -> list[dict]:
    raised = []
    for v in verdicts:
        if v.get("status") == "red":
            a = repo.raise_alert("red", v["dag_id"], v["business_date"], "high", f"{v.get('pipeline_id') or v['dag_id']}: {v.get('reason')}")
            if a:
                a["sent_to"] = dispatch(a)
                raised.append(a)
        else:
            repo.clear_alerts("red", v["dag_id"], v["business_date"])
    for g in gaps:
        a = repo.raise_alert(g["kind"], g.get("dag_id"), g.get("business_date"), g.get("severity", "medium"), g["message"], what=str(g.get("what") or ""))
        if a:
            a["sent_to"] = dispatch(a)
            raised.append(a)
    for d in divergences:
        a = repo.raise_alert("divergence", d.get("dag_id"), d.get("business_date"), "low", d["message"], what=d.get("measure", ""))
        if a:
            a["sent_to"] = dispatch(a)
            raised.append(a)
    for d in drifts:
        a = repo.raise_alert("drift", None, None, "medium", f"{d.get('interface')}: RAW table and contract v{d.get('version')} disagree; missing {d.get('missing_in_raw')}, extra {d.get('extra_in_raw')}", what=str(d.get("interface")))
        if a:
            a["sent_to"] = dispatch(a)
            raised.append(a)
    return raised
