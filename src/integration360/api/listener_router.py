"""The event listener's endpoints. Two ways in for the task pods' structured
events: the HTTP Event Collector shape the cluster log forwarder already speaks
(POST /services/collector/event, Authorization: Splunk <token>), so this service
is configured as a second sink beside Splunk with no change to the pods; and a
plain JSON or NDJSON posting on /integration360/ingest/events. Both dedupe on
the stable event id. The stream, the replay and the listener's own health are
read here too."""
from __future__ import annotations

import json
from datetime import datetime, timedelta

from fastapi import APIRouter, HTTPException, Query, Request

from ..engine.gate import evaluate as gate_eval
from ..ingest import ingest_events, replay_events, verify
from ..store import repo
from .deps import conf, date_param, sources

router = APIRouter()


async def _verified_body(request: Request) -> bytes:
    raw = await request.body()
    v = verify(raw, dict(request.headers))
    if v not in ("ok", "unsigned"):
        raise HTTPException(401, v)
    return raw


@router.post("/ingest/events", status_code=202)
async def ingest(request: Request):
    raw = await _verified_body(request)
    try:
        return ingest_events(raw, source="ingest")
    except ValueError as e:
        raise HTTPException(400, f"events not parseable: {e}") from e


@router.post("/services/collector/event", status_code=200, include_in_schema=True)
@router.post("/services/collector", status_code=200, include_in_schema=False)
async def hec(request: Request):
    """Splunk HEC compatible: one JSON object, or several concatenated or newline-separated. Answers the way HEC does, and with
    indexer acknowledgement when the sender uses a channel: the ackId is handed out only after the rows are written, so an
    acknowledged event is a stored event."""
    raw = await _verified_body(request)
    try:
        r = ingest_events(raw, source="hec")
    except ValueError as e:
        return {"text": f"Invalid data format: {e}", "code": 6}
    out = {"text": "Success", "code": 0, **r}
    channel = request.headers.get("x-splunk-request-channel")
    if channel:
        out["ackId"] = _acks.issue(channel)
    return out


@router.post("/services/collector/ack", status_code=200, include_in_schema=False)
async def hec_ack(request: Request):
    """{"acks": [ids]} -> {"acks": {id: true|false}}. Every id this service issued is true: the write happened before the id was given."""
    raw = await _verified_body(request)
    try:
        body = json.loads(raw or b"{}")
    except ValueError:
        body = {}
    channel = request.headers.get("x-splunk-request-channel") or ""
    ids = body.get("acks") if isinstance(body, dict) else None
    return {"acks": {str(i): _acks.known(channel, i) for i in (ids or [])}}


@router.get("/services/collector/health", include_in_schema=False)
def hec_health():
    return {"text": "HEC is healthy", "code": 17}


class _Acks:
    """Ack ids per channel, in memory. An id is known once issued, and nothing is issued before the batch is stored."""

    def __init__(self):
        self.next: dict[str, int] = {}

    def issue(self, channel: str) -> int:
        n = self.next.get(channel, 0)
        self.next[channel] = n + 1
        return n

    def known(self, channel: str, ack_id) -> bool:
        try:
            return int(ack_id) < self.next.get(channel, 0)
        except (TypeError, ValueError):
            return False


_acks = _Acks()


@router.get("/events/stream")
def stream(dag_id: str | None = None, date: str | None = None, event: str | None = None, correlation_id: str | None = None,
           minutes: int = Query(0, ge=0, le=10080), limit: int = Query(200, ge=1, le=2000)):
    since = datetime.utcnow() - timedelta(minutes=minutes) if minutes else None
    rows = repo.events(dag_id, date_param(date) if date else None, since, event, correlation_id, limit)
    return {"events": rows, "counts": repo.event_counts(date_param(date) if date else None)}


@router.post("/events/replay")
def replay(dag_id: str | None = None, date: str | None = None, minutes: int = Query(0, ge=0, le=20160), limit: int = Query(5000, ge=1, le=50000)):
    """Re-derive runs, tasks and tests from the stored events of a window. The archive is the truth; this is idempotent."""
    since = datetime.utcnow() - timedelta(minutes=minutes) if minutes else None
    return replay_events(dag_id, date_param(date) if date else None, since, limit)


@router.get("/listener")
def listener(request: Request, date: str | None = None):
    """The hub's event listener: offsets and lag per topic and partition, the system events of the date, and the gate's two arms."""
    bd = date_param(date)
    s, src = conf(request), sources(request)
    parts = src.events.listener(None, s.listener_stall_minutes) if src.events.available else []
    sys_events = src.events.system_events(bd) if src.events.available else []
    boxes = src.events.boxes(bd) if src.events.available else []
    configs = src.control.configs() if src.control.available else []
    registry = src.control.registry(bd) if src.control.available else []
    gate = gate_eval(s, bd, boxes, sys_events, configs, registry, src.control.date_control(bd) if src.control.available else None)
    topics = {}
    for l in parts:
        t = topics.setdefault(l["topic"], {"topic": l["topic"], "partitions": 0, "lag": 0, "stalled": 0, "last_event_at": None})
        t["partitions"] += 1
        t["lag"] += int(l.get("lag") or 0)
        t["stalled"] += 1 if l.get("stalled") else 0
        if l.get("last_event_at") and (t["last_event_at"] is None or l["last_event_at"] > t["last_event_at"]):
            t["last_event_at"] = l["last_event_at"]
    return {"business_date": bd, "topics": list(topics.values()), "partitions": parts, "system_events": sys_events, "gate": gate,
            "ingest": repo.event_counts(bd), "source": {"event_offset": src.events.available, "system_event": src.events.available}}
