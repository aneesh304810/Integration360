"""The scheduled observation: every I360_OBSERVE_EVERY_S seconds, pull what the
pull-mode sources have since the last cycle, then observe today and yesterday.
A thread, not a queue: one process observes; a second replica only serves."""
from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timedelta, timezone

from ..adapters import Sources
from ..config import settings
from .collect import collect
from .observe import business_dates

log = logging.getLogger("integration360.scheduler")


class Scheduler:
    def __init__(self, src: Sources, every_s: int | None = None):
        self.src = src
        self.every = every_s if every_s is not None else settings().observe_every_s
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.last_cycle: dict | None = None
        self.last_since = datetime.now(timezone.utc) - timedelta(hours=6)
        self.last_purge: str | None = None

    def start(self) -> None:
        if self.every <= 0 or self._thread:
            return
        self._thread = threading.Thread(target=self._loop, name="i360-observe", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def cycle(self) -> dict:
        since = self.last_since
        self.last_since = datetime.now(timezone.utc)
        res = collect(self.src, business_dates(back=1), since, mode="cycle", requested_by="scheduler")
        pulled = res.get("pulled_json") or {}
        purged = None
        today = datetime.now(timezone.utc).date().isoformat()
        if self.last_purge != today:
            from ..store.retention import purge
            purged = purge()
            self.last_purge = today
        self.last_cycle = {"pulled": pulled, "verdicts": res.get("verdicts") or 0, "gaps": res.get("gaps") or 0, "status": res["status"], "collection_id": res["collection_id"],
                           "at": (res.get("ended_at") or datetime.now(timezone.utc)).isoformat(), "purged": purged}
        return self.last_cycle

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.cycle()
            except Exception as e:  # noqa: BLE001
                log.exception("observation cycle failed: %s", type(e).__name__)
            self._stop.wait(self.every)
