"""ADP-7 loader_status_reader: the outbound channel. The submission registry holds
one row per loader submission (generated, submitted, notified, terminal) and a
status row per source that reported it: the provider's callback and the hub's
own poll. Both sources are returned on the row so precedence can be applied
and shown; a terminal state never regresses."""
from __future__ import annotations

from datetime import datetime

from ..services.status_precedence import resolve
from .oracle import Source, qualified

TERMINAL = ("ACCEPTED", "COMPLETED", "REJECTED", "FAILED")


class LoaderStatusReader:
    def __init__(self, source: Source):
        self.src = source

    @property
    def available(self) -> bool:
        return self.src.available

    def submissions(self, business_date: str, now: datetime | None = None) -> list[dict]:
        try:
            ts, tst = qualified("submission"), qualified("submission_status")
        except ValueError:
            return []
        subs = self.src.query(f"SELECT SUBMISSION_ID, LOADER_TYPE, BUSINESS_DATE, GENERATED_AT, SUBMITTED_AT, CURRENT_STATUS, TERMINAL, ROWS_SENT FROM {ts} "
                              f"WHERE BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD') ORDER BY GENERATED_AT", {"bd": business_date})
        sts = self.src.query(f"SELECT SUBMISSION_ID, STATUS, SOURCE, PROCESSED_COUNT, REJECTED_COUNT, MESSAGE_ID, RECEIVED_AT FROM {tst} "
                             f"WHERE SUBMISSION_ID IN (SELECT SUBMISSION_ID FROM {ts} WHERE BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD')) ORDER BY RECEIVED_AT", {"bd": business_date})
        by = {}
        for s in sts:
            by.setdefault(str(s.get("submission_id")), []).append(s)
        now = now or datetime.utcnow()
        out = []
        for s in subs:
            sid = str(s.get("submission_id"))
            obs = [{"source": "poll" if str(x.get("source") or "").lower() == "poll" else "notify", "kind": "submission", "state": str(x.get("status") or ""),
                    "at": x.get("received_at") or datetime.min, "processed": x.get("processed_count"), "rejected": x.get("rejected_count"), "message_id": x.get("message_id")}
                   for x in by.get(sid, [])]
            win = resolve(obs)
            cur = str((win or {}).get("state") or s.get("current_status") or "").upper()
            last_at = (win or {}).get("at") if win else None
            anchor = s.get("submitted_at") or s.get("generated_at")
            age = (now - anchor).total_seconds() / 60 if isinstance(anchor, datetime) and cur not in TERMINAL else 0
            out.append({"submission_id": sid, "loader": str(s.get("loader_type") or "").upper(), "business_date": business_date,
                        "generated_at": s.get("generated_at"), "submitted_at": s.get("submitted_at"), "current_status": cur,
                        "terminal": cur in TERMINAL or str(s.get("terminal") or "").upper() in ("Y", "1", "TRUE"), "rows_sent": s.get("rows_sent"),
                        "accepted": (win or {}).get("processed"), "rejected": (win or {}).get("rejected"), "winning_source": (win or {}).get("source"),
                        "last_status_at": last_at if isinstance(last_at, datetime) else None, "age_min": round(age), "observations": len(obs)})
        return out
