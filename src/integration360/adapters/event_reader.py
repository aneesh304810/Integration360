"""The event channel: micro-batch boxes from the hub's registry. A box is opened
per partition between a start and an end marker; it closes only when its
sequence is complete. What is observable: boxes per topic and partition, their
state, how many events, how many gaps, and how long an open box has been open.
What is not: what changed inside an event; the envelope carries no data."""
from __future__ import annotations

from datetime import datetime

from .oracle import Source, qualified


class EventReader:
    def __init__(self, source: Source):
        self.src = source

    @property
    def available(self) -> bool:
        return self.src.available

    def boxes(self, business_date: str, now: datetime | None = None) -> list[dict]:
        try:
            t = qualified("micro_batch")
        except ValueError:
            return []
        rows = self.src.query(f"SELECT MICRO_BATCH_ID, TOPIC, PARTITION_NO, BUSINESS_DATE, STATUS, EVENT_COUNT, GAP_COUNT, FIRST_SEQUENCE, LAST_SEQUENCE, OPENED_AT, CLOSED_AT, ERROR_DETAIL "
                              f"FROM {t} WHERE BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD') ORDER BY TOPIC, PARTITION_NO, OPENED_AT", {"bd": business_date})
        now = now or datetime.utcnow()
        out = []
        for r in rows:
            st = str(r.get("status") or "").upper()
            opened, closed = r.get("opened_at"), r.get("closed_at")
            open_min = (now - opened).total_seconds() / 60 if isinstance(opened, datetime) and not isinstance(closed, datetime) else 0
            out.append({"box_id": str(r.get("micro_batch_id") or ""), "topic": str(r.get("topic") or ""), "partition": r.get("partition_no"),
                        "business_date": business_date, "status": st, "events": r.get("event_count") or 0, "gaps": r.get("gap_count") or 0,
                        "first_sequence": r.get("first_sequence"), "last_sequence": r.get("last_sequence"), "opened_at": opened, "closed_at": closed,
                        "open_minutes": round(open_min), "error_detail": str(r.get("error_detail") or "")[:500] or None})
        return out

    # ---- the listener itself: the BBH-hosted consumer that reads the tag off the queue
    def listener(self, now: datetime | None = None, stall_minutes: int = 20) -> list[dict]:
        """One row per topic and partition from the listener's offset table: committed offset against the head,
        the time of the last envelope, and whether the partition is stalled (lag with no envelope for stall_minutes)."""
        try:
            t = qualified("event_offset")
        except ValueError:
            return []
        rows = self.src.query(f"SELECT TOPIC, PARTITION_NO, CONSUMER_GROUP, COMMITTED_OFFSET, HEAD_OFFSET, LAST_EVENT_TS, UPDATED_AT FROM {t} ORDER BY TOPIC, PARTITION_NO")
        now = now or datetime.utcnow()
        out = []
        for r in rows:
            committed, head = r.get("committed_offset"), r.get("head_offset")
            lag = (int(head) - int(committed)) if isinstance(head, (int, float)) and isinstance(committed, (int, float)) else None
            last = r.get("last_event_ts")
            idle = (now - last).total_seconds() / 60 if isinstance(last, datetime) else None
            stalled = bool(lag and lag > 0 and (idle is None or idle > stall_minutes))
            out.append({"topic": str(r.get("topic") or ""), "partition": r.get("partition_no"), "consumer_group": str(r.get("consumer_group") or ""),
                        "committed_offset": committed, "head_offset": head, "lag": lag, "last_event_at": last, "idle_minutes": round(idle) if idle is not None else None,
                        "stalled": stalled, "updated_at": r.get("updated_at")})
        return out

    def system_events(self, business_date: str) -> list[dict]:
        """The provider's system events for the date (event 2 EDB: end-of-day processing complete; event 5: pricing complete)."""
        try:
            t = qualified("system_event")
        except ValueError:
            return []
        rows = self.src.query(f"SELECT EVENT_ID, EVENT_NAME, BATCH_DT, ONLINE_DT, RECEIVED_AT FROM {t} WHERE BATCH_DT = TO_DATE(:bd, 'YYYY-MM-DD') ORDER BY RECEIVED_AT", {"bd": business_date})
        return [{"event_id": str(r.get("event_id") or ""), "name": str(r.get("event_name") or "").upper(), "business_date": business_date,
                 "online_date": r.get("online_dt"), "received_at": r.get("received_at")} for r in rows]
