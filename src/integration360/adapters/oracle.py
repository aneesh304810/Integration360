"""The one Oracle connection the readers share: read-only, counts and identifiers
only. Every reader takes a `source` with a `query(sql, binds)` method, so tests
hand in a fake and never need a database. Table names come from settings and
are checked as identifiers before they go into SQL."""
from __future__ import annotations

import re
from typing import Protocol

from ..config import settings

IDENT = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]{0,127}$")


def ident(name: str) -> str:
    s = str(name or "").strip()
    if not IDENT.match(s):
        raise ValueError(f"not an identifier: {s[:40]}")
    return s.upper()


def qualified(table_key: str) -> str:
    """The configured table for a key, schema-qualified when a schema is set. ValueError when the table is not configured."""
    s = settings()
    t = s.tables.get(table_key) or ""
    if not t:
        raise ValueError(f"{table_key} is not configured")
    return (ident(s.oracle_schema) + "." if s.oracle_schema else "") + ident(t)


class Source(Protocol):
    def query(self, sql: str, binds: dict | None = None) -> list[dict]: ...
    @property
    def available(self) -> bool: ...
    @property
    def reason(self) -> str: ...


class OracleSource:
    """Opens a connection per query; the readers are called a few times a cycle, not a thousand."""

    def __init__(self, dsn: str, user: str, password: str, name: str = "I360_ORACLE_DSN"):
        self._dsn, self._user, self._password, self._name = dsn, user, password, name
        self._reason = ""

    @property
    def available(self) -> bool:
        return bool(self._dsn and self._user)

    @property
    def reason(self) -> str:
        return self._reason or ("" if self.available else f"{self._name} not set")

    def query(self, sql: str, binds: dict | None = None) -> list[dict]:
        if not self.available:
            return []
        try:
            import oracledb  # noqa: PLC0415
        except ImportError:
            self._reason = "oracledb is not installed (pip install integration360[oracle])"
            return []
        try:
            with oracledb.connect(user=self._user, password=self._password, dsn=self._dsn) as conn:
                with conn.cursor() as cur:
                    cur.execute(sql, binds or {})
                    cols = [d[0].lower() for d in cur.description]
                    out = []
                    for row in cur.fetchall():
                        rec = {}
                        for k, v in zip(cols, row):
                            rec[k] = v.read() if hasattr(v, "read") else v
                        out.append(rec)
                    self._reason = ""
                    return out
        except Exception as e:  # noqa: BLE001
            # the error code says what went wrong (ORA-12154: cannot resolve the connect identifier; ORA-01017: bad credentials;
            # DPY-6005: cannot connect); the message text, which may carry a host, stays out
            m = re.search(r"\b(ORA|DPY|DPI)-\d{4,5}\b", str(e))
            self._reason = f"{type(e).__name__} {m.group(0)}" if m else type(e).__name__
            return []


class FakeSource:
    """For tests: rows keyed by the table name the SQL mentions."""

    def __init__(self, tables: dict[str, list[dict]] | None = None, available: bool = True):
        self.tables = {k.upper(): v for k, v in (tables or {}).items()}
        self._available = available
        self.calls: list[tuple[str, dict]] = []

    @property
    def available(self) -> bool:
        return self._available

    @property
    def reason(self) -> str:
        return "" if self._available else "fake source unavailable"

    def query(self, sql: str, binds: dict | None = None) -> list[dict]:
        self.calls.append((sql, binds or {}))
        if not self._available:
            return []
        up = sql.upper()
        for name, rows in self.tables.items():
            if re.search(rf"\b{re.escape(name)}\b", up):
                return [dict(r) for r in rows]
        return []


def default_source() -> Source:
    """The control connection: FILE_SCHEMA_CONFIG, FILE_REGISTRY, BBH_BUSINESS_DATE_CONTROL, the channel tables, the RAW_* tables."""
    s = settings()
    return OracleSource(s.oracle_dsn, s.oracle_user, s.oracle_password)


def staging_source(control: Source) -> Source:
    """The staging connection (STG_* models). The same object as the control connection when it points at the same
    database and user, so the bad-rows join can stay in SQL; otherwise its own, and the join happens in memory."""
    s = settings()
    if (s.staging_dsn, s.staging_user) == (s.oracle_dsn, s.oracle_user):
        return control
    return OracleSource(s.staging_dsn, s.staging_user, s.staging_password, name="I360_STAGING_DSN")


def target_source() -> Source | None:
    """The target connection (the marts); None when not configured."""
    s = settings()
    return OracleSource(s.target_dsn, s.target_user, s.target_password, name="I360_TARGET_DSN") if s.target_dsn else None
