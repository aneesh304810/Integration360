"""SVC-3 redactor: the one place a line from a log, a message or an error passes
before it is stored or served. Keeps what a person needs to troubleshoot (the
code, the table, the column, the count) and removes what must never leave the
source: hosts and URLs, addresses, credentials, connection strings, and long
digit runs that could be an account or a card."""
from __future__ import annotations

import re

_PATTERNS = [
    (re.compile(r"(?i)\b(password|passwd|pwd|secret|token|api[_-]?key|authorization)\s*[=:]\s*\S+"), r"\1=<redacted>"),
    (re.compile(r"(?i)bearer\s+[A-Za-z0-9._\-]+"), "Bearer <redacted>"),
    (re.compile(r"(?i)\b[a-z][a-z0-9+.-]*://[^\s'\"<>]+"), "<url>"),
    (re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"), "<email>"),
    (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?::\d{2,5})?\b"), "<ip>"),
    (re.compile(r"\b(?:[a-z0-9-]+\.){2,}(?:com|net|org|io|internal|local|svc|corp|bank|invalid|test|example|lan)\b(?::\d{2,5})?", re.I), "<host>"),
    (re.compile(r"\b(?:[a-z0-9-]+\.)(?:internal|local|svc|corp|invalid|test|example|lan)\b(?::\d{2,5})?", re.I), "<host>"),   # one-label private names
    (re.compile(r"(?i)\b(host(?:name)?|server|address)\s*[=:]?\s*(['\"])[^'\"]+\2"), r"\1 '<host>'"),                  # a driver quoting the host it could not reach
    (re.compile(r"(?i)\b(?:jdbc|oracle|postgres(?:ql)?|mysql|mssql):[^\s'\"]+"), "<connection>"),
    (re.compile(r"\b\d{9,}\b"), "<number>"),
]


def redact(text: str | None, limit: int = 2000) -> str:
    s = "" if text is None else str(text)
    for pat, rep in _PATTERNS:
        s = pat.sub(rep, s)
    s = s.strip()
    return s if len(s) <= limit else s[: limit - 1] + "\u2026"


def redact_dict(d: dict, keys: tuple[str, ...] = ("error_detail", "message", "observed", "expected")) -> dict:
    return {k: (redact(v) if k in keys and v is not None else v) for k, v in d.items()}
