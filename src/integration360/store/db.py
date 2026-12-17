"""The store engine: SQLite by default, Oracle when I360_STORE_URL says so. One
engine per process, tables created on first use, idempotent."""
from __future__ import annotations

from datetime import datetime

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from ..config import settings
from .schema import metadata

_engine: Engine | None = None


def engine() -> Engine:
    global _engine
    if _engine is None:
        url = settings().store_url
        kw = {"future": True}
        if url.startswith("sqlite"):
            kw["connect_args"] = {"check_same_thread": False}
        _engine = create_engine(url, **kw)
        metadata.create_all(_engine)
    return _engine


def reset_engine(url: str | None = None) -> None:
    """For tests: point the store elsewhere (an in-memory SQLite, say) and rebuild."""
    global _engine
    if _engine is not None:
        _engine.dispose()
    _engine = None
    if url:
        settings().store_url = url
    engine()


def now() -> datetime:
    return datetime.utcnow().replace(microsecond=0)


def ping() -> bool:
    try:
        with engine().connect() as c:
            c.execute(text("SELECT 1"))
        return True
    except Exception:  # noqa: BLE001
        return False
