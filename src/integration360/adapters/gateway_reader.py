"""The API channel: what the CP API gateway logged for each call. Two ways to read
it: the gateway's admin endpoint over HTTP (I360_GATEWAY_URL) or its log table
(I360_T_GATEWAY_LOG). Either way the call record is the gateway's summary of
the request and the response (ids, statuses, counts, latency), never a payload
body. Request and response summaries pass the redactor."""
from __future__ import annotations

from datetime import datetime

import httpx

from ..services.redactor import redact
from .oracle import Source, qualified


def _outcome(http_status, decision: str = "") -> str:
    d = str(decision or "").upper()
    if d in ("ACCEPTED", "REJECTED", "CONFIRMED", "DENIED"):
        return d
    if d in ("DENY", "BLOCK", "BLOCKED"):
        return "DENIED"
    if d in ("ALLOW", "ALLOWED"):
        d = ""
    try:
        s = int(http_status)
    except (TypeError, ValueError):
        return "UNKNOWN"
    if s in (401, 403):
        return "DENIED"
    return "ACCEPTED" if 200 <= s < 300 else ("REJECTED" if 400 <= s < 500 else ("ERROR" if s >= 500 else "UNKNOWN"))


def _call(r: dict) -> dict:
    http = r.get("http_status") or r.get("status_code") or r.get("http")
    return {"time": r.get("called_at") or r.get("time") or r.get("ts"), "method": str(r.get("method") or "").upper(), "route": str(r.get("route") or r.get("path") or ""),
            "caller": str(r.get("caller") or r.get("client_id") or ""), "request": redact(r.get("request_summary") or r.get("request") or "", 400),
            "http": int(http) if str(http or "").isdigit() else None, "response": redact(r.get("response_summary") or r.get("response") or "", 400),
            "ms": r.get("latency_ms") or r.get("ms"), "outcome": _outcome(http, r.get("decision") or r.get("outcome") or ""),
            "submission_id": str(r.get("submission_id") or "") or None, "message_id": str(r.get("message_id") or "") or None,
            "correlation_id": str(r.get("correlation_id") or "") or None}


class GatewayReader:
    def __init__(self, source: Source | None = None, url: str = "", token: str = "", transport: httpx.BaseTransport | None = None):
        self.src, self.url, self.token, self.transport = source, url.rstrip("/"), token, transport
        self.reason = ""

    @property
    def available(self) -> bool:
        return bool(self.url) or bool(self.src and self.src.available)

    def calls(self, business_date: str, route: str | None = None) -> list[dict]:
        if self.url:
            return self._http(business_date, route)
        if not self.src:
            return []
        try:
            t = qualified("gateway_log")
        except ValueError:
            return []
        rows = self.src.query(f"SELECT CALLED_AT, METHOD, ROUTE, CALLER, REQUEST_SUMMARY, HTTP_STATUS, RESPONSE_SUMMARY, LATENCY_MS, DECISION, SUBMISSION_ID, MESSAGE_ID, CORRELATION_ID "
                              f"FROM {t} WHERE TRUNC(CALLED_AT) = TO_DATE(:bd, 'YYYY-MM-DD') ORDER BY CALLED_AT", {"bd": business_date})
        return [_call(r) for r in rows]

    def _http(self, business_date: str, route: str | None) -> list[dict]:
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        params = {"date": business_date}
        if route:
            params["route"] = route
        try:
            with httpx.Client(timeout=15, transport=self.transport) as c:
                r = c.get(f"{self.url}/calls", params=params, headers=headers)
                r.raise_for_status()
                data = r.json()
            self.reason = ""
        except Exception as e:  # noqa: BLE001
            self.reason = type(e).__name__
            return []
        items = data.get("calls") if isinstance(data, dict) else data
        return [_call(x) for x in (items or []) if isinstance(x, dict)]


def stats(calls: list[dict]) -> dict:
    """Per route: calls, accepted, rejected, errors, p50 latency."""
    by: dict[str, dict] = {}
    for c in calls:
        key = _pattern(c.get("route") or "")
        b = by.setdefault(key, {"route": key, "calls": 0, "accepted": 0, "rejected": 0, "errors": 0, "latencies": []})
        b["calls"] += 1
        b[{"ACCEPTED": "accepted", "CONFIRMED": "accepted", "REJECTED": "rejected", "DENIED": "rejected", "ERROR": "errors"}.get(c.get("outcome"), "errors" if c.get("http") is None else "accepted")] += 1
        if isinstance(c.get("ms"), (int, float)):
            b["latencies"].append(float(c["ms"]))
    out = []
    for b in by.values():
        lat = sorted(b.pop("latencies"))
        b["p50_ms"] = round(lat[len(lat) // 2]) if lat else None
        out.append(b)
    return {"routes": sorted(out, key=lambda x: -x["calls"]), "calls": len(calls), "rejected": sum(1 for c in calls if c.get("outcome") in ("REJECTED", "DENIED")),
            "errors": sum(1 for c in calls if c.get("outcome") == "ERROR")}


def _pattern(route: str) -> str:
    """Collapse identifiers in a path so calls group by route: /submissions/SUB-1/status -> /submissions/{id}/status."""
    parts = []
    for seg in route.split("?")[0].split("/"):
        parts.append("{id}" if seg and (any(ch.isdigit() for ch in seg) or seg.isupper() and "-" in seg) else seg)
    return "/".join(parts)
