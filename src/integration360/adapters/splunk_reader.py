"""ADP-11 splunk_reader: the same events the listener takes from the forwarder,
pulled from Splunk by search when the forwarder cannot be given a second sink.
Runs a oneshot search over the index and sourcetypes that hold the task pods'
stdout (the dbt JSON log, the Airflow task runner's structured lines, the
loader's EVENT lines) since the last pull, and hands each raw line to the
listener's parser. Read-only; needs a token with search on that index."""
from __future__ import annotations

from datetime import datetime, timezone

import httpx

from ..services.redactor import redact


class SplunkReader:
    def __init__(self, url: str, token: str = "", index: str = "", sourcetypes: str = "", extra: str = "", transport: httpx.BaseTransport | None = None, max_results: int = 10000):
        self.url, self.token, self.index, self.extra, self.transport, self.max = (url or "").rstrip("/"), token, index, extra, transport, max_results
        self.sourcetypes = [s.strip() for s in (sourcetypes or "").split(",") if s.strip()]
        self.reason = ""

    @property
    def available(self) -> bool:
        return bool(self.url and self.index)

    def _client(self) -> httpx.Client:
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return httpx.Client(base_url=self.url, headers=headers, timeout=60, transport=self.transport, verify=True)

    def query(self, since: datetime) -> str:
        st = ""
        if self.sourcetypes:
            st = " (" + " OR ".join(f"sourcetype={s}" for s in self.sourcetypes) + ")"
        return f"search index={self.index}{st} {self.extra}".strip() + " | fields _time, _raw, dag_id, run_id, task_id, try_number, map_index, business_date"

    def pull(self, since: datetime) -> list[dict]:
        """Raw lines as HEC-shaped items {time, event: <raw>, fields: {...}}, oldest first."""
        if not self.available:
            return []
        earliest = since.astimezone(timezone.utc) if since.tzinfo else since.replace(tzinfo=timezone.utc)
        out = []
        try:
            with self._client() as c:
                r = c.post("/services/search/jobs", data={"search": self.query(since), "exec_mode": "oneshot", "output_mode": "json", "count": str(self.max),
                                                           "earliest_time": earliest.strftime("%Y-%m-%dT%H:%M:%S"), "latest_time": "now"})
                if r.status_code != 200:
                    self.reason = f"Splunk answered HTTP {r.status_code}"
                    return []
                for row in (r.json() or {}).get("results") or []:
                    fields = {k: v for k, v in row.items() if k in ("dag_id", "run_id", "task_id", "try_number", "map_index", "business_date") and v not in (None, "")}
                    out.append({"time": row.get("_time"), "event": row.get("_raw") or "", "fields": fields})
        except Exception as e:  # noqa: BLE001
            self.reason = redact(f"{type(e).__name__}: {e}", 200)
            return []
        out.reverse()   # Splunk returns newest first
        return out

    def ping(self) -> dict:
        try:
            with self._client() as c:
                r = c.get("/services/server/info", params={"output_mode": "json"})
            if r.status_code in (401, 403):
                return {"ok": False, "detail": f"Splunk refused the token (HTTP {r.status_code})"}
            if r.status_code != 200:
                return {"ok": False, "detail": f"Splunk answered HTTP {r.status_code}"}
            ver = ((r.json() or {}).get("entry") or [{}])[0].get("content", {}).get("version")
            return {"ok": True, "detail": f"connected; Splunk {ver or ''}; index {self.index}".strip()}
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "detail": redact(f"{type(e).__name__}: {e}", 200)}
