"""The store engine: SQLite by default, Oracle when I360_STORE_URL says so. One
engine per process, tables created on first use, idempotent."""
from __future__ import annotations

from datetime import datetime

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from ..config import settings
from .schema import metadata

_engine: Engine | None = None


def normalize_url(url: str) -> str:
    """A plain `oracle://` URL means SQLAlchemy's default Oracle driver, cx_Oracle, which is not installed; the
    service ships python-oracledb, so that spelling (and the explicit cx_oracle one) is read as `oracle+oracledb://`."""
    u = (url or "").strip()
    low = u.lower()
    if low.startswith("oracle://"):
        u = "oracle+oracledb://" + u[len("oracle://"):]
    elif low.startswith("oracle+cx_oracle://"):
        u = "oracle+oracledb://" + u[len("oracle+cx_oracle://"):]
    if u.lower().startswith("oracle+oracledb://"):
        # SQLAlchemy reads `host:port/name` as a SID; Oracle listeners here answer to service names, so `/name` with no
        # service_name or sid in the query is rewritten as `/?service_name=name`
        from urllib.parse import urlsplit, urlunsplit
        p = urlsplit(u)
        name = (p.path or "").strip("/")
        q = (p.query or "").lower()
        if name and "service_name=" not in q and "sid=" not in q:
            query = f"service_name={name}" + (f"&{p.query}" if p.query else "")
            u = urlunsplit((p.scheme, p.netloc, "/", query, p.fragment))
    return u


def engine() -> Engine:
    global _engine
    if _engine is None:
        url = normalize_url(settings().store_url)
        kw = {"future": True}
        if url.startswith("sqlite"):
            kw["connect_args"] = {"check_same_thread": False}
        _engine = create_engine(url, **kw)
        metadata.create_all(_engine)
        ensure_columns(_engine)
    return _engine


def ensure_columns(e: Engine) -> list[str]:
    """CP 360 created i360_run, i360_task, i360_test and i360_note before this service existed, with the same columns;
    where a table is already there, any column this schema has and the table lacks is added. Nothing is dropped or
    retyped. Returns the columns added, as table.column."""
    from sqlalchemy import inspect
    insp = inspect(e)
    added = []
    existing = set(insp.get_table_names())
    with e.begin() as c:
        for t in metadata.sorted_tables:
            if t.name not in existing:
                continue
            have = {col["name"].lower() for col in insp.get_columns(t.name)}
            for col in t.columns:
                if col.name.lower() in have:
                    continue
                ctype = col.type.compile(dialect=e.dialect)
                c.execute(text(f"ALTER TABLE {t.name} ADD {col.name} {ctype}" if e.dialect.name == "oracle" else f"ALTER TABLE {t.name} ADD COLUMN {col.name} {ctype}"))
                added.append(f"{t.name}.{col.name}")
    return added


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
        e = engine()
        with e.connect() as c:
            c.execute(text("SELECT 1 FROM dual" if e.dialect.name == "oracle" else "SELECT 1"))
        return True
    except Exception:  # noqa: BLE001
        return False


def ping_reason() -> str:
    """Why the store does not answer, as one line with no credentials in it."""
    try:
        e = engine()
        with e.connect() as c:
            c.execute(text("SELECT 1 FROM dual" if e.dialect.name == "oracle" else "SELECT 1"))
        return ""
    except ModuleNotFoundError as ex:
        if "cx_Oracle" in str(ex):
            return "the URL asks for the cx_Oracle driver; write it as oracle+oracledb://... (the service ships python-oracledb)"
        return f"driver missing: {ex.name}; pip install 'integration360[oracle]'"
    except Exception as ex:  # noqa: BLE001
        return type(ex).__name__
