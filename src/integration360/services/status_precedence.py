"""SVC-4 status precedence: when two sources report the same thing, which one wins.
The rules the hub design states: a poll wins over a notification, a terminal
state never regresses, and the later observation wins among equals."""
from __future__ import annotations

from datetime import datetime

from .status_normalizer import TERMINAL, normalize

_SOURCE_RANK = {"poll": 3, "registry": 3, "oracle": 3, "airflow": 2, "dbt": 2, "callback": 1, "notify": 1, "gateway": 1, "check": 1}


def resolve(observations: list[dict]) -> dict | None:
    """observations: [{source, kind, state, at}] where kind names the vocabulary (airflow, dbt, loader, submission, box, gateway).
    Returns the winning observation with its normalised state, or None."""
    if not observations:
        return None
    best = None
    for o in observations:
        n = normalize(o.get("kind") or o.get("source") or "", o.get("state"))
        cand = {**o, "normalized": n, "_rank": _SOURCE_RANK.get(str(o.get("source") or "").lower(), 0), "_at": o.get("at") or datetime.min}
        if best is None:
            best = cand
            continue
        # a terminal state is never replaced by a non-terminal one, whatever the source
        if best["normalized"] in TERMINAL and n not in TERMINAL:
            continue
        if n in TERMINAL and best["normalized"] not in TERMINAL:
            best = cand
            continue
        if cand["_rank"] > best["_rank"] or (cand["_rank"] == best["_rank"] and cand["_at"] > best["_at"]):
            best = cand
    out = {k: v for k, v in best.items() if not k.startswith("_")}
    return out
