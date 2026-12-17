"""What the routers need from the app: the sources and the settings, held on
app.state so tests can swap them for fakes."""
from __future__ import annotations

import re

from fastapi import HTTPException, Request

from ..adapters import Sources
from ..config import Settings

DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def sources(request: Request) -> Sources:
    return request.app.state.sources


def conf(request: Request) -> Settings:
    return request.app.state.settings


def date_param(d: str | None) -> str:
    from datetime import datetime
    if not d:
        return datetime.utcnow().date().isoformat()
    if not DATE.match(d):
        raise HTTPException(400, "date must be YYYY-MM-DD")
    return d
