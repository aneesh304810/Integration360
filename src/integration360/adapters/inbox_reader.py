"""ADP-4 inbox_reader: the shared notification inbox the provider pushes to. Not
owned by this service; whoever owns the mailbox has to expose it. The reader
exists so the estate board can say honestly that this source is not connected,
instead of silently showing nothing."""
from __future__ import annotations


class InboxReader:
    available = False
    reason = "not owned: the notification inbox has no reader; statuses come from the gateway callback and the poll"

    def notifications(self, business_date: str) -> list[dict]:  # noqa: ARG002
        return []
