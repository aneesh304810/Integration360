"""Is this posting ours? Two ways in: the HMAC header X-I360-Signature (sha256=<hex>
over the body, keyed with I360_WEBHOOK_SECRET) or Authorization: Bearer
<I360_INGEST_TOKEN>. With neither configured the service accepts unsigned
postings and says so on /health."""
from __future__ import annotations

import hashlib
import hmac

from ..config import settings


def verify(body: bytes, headers: dict) -> str:
    s = settings()
    h = {str(k).lower(): v for k, v in (headers or {}).items()}
    if s.ingest_token and h.get("authorization", "") in (f"Bearer {s.ingest_token}", f"Splunk {s.ingest_token}"):
        return "ok"
    if s.webhook_secret:
        sig = h.get("x-i360-signature", "")
        want = "sha256=" + hmac.new(s.webhook_secret.encode(), body or b"", hashlib.sha256).hexdigest()
        if sig and hmac.compare_digest(sig, want):
            return "ok"
        return "bad signature" if sig else "missing signature"
    if s.ingest_token:
        return "missing token"
    return "unsigned"


def sign(body: bytes, secret: str) -> str:
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
