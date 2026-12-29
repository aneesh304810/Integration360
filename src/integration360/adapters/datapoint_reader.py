"""Data point time travel: the versions of one business record, read live from the hub. A version is a row as one file
delivered it: the business date's own delivery, then every change-feed row for the same key, each stamped by the loader
with FILE_REGISTRY_ID and FILE_ROW_NUMBER and known from the moment that file finished loading (FILE_REGISTRY.LOAD_END_TS).
"Now" is the stage 2 row as it stands. Values pass through to the caller; this module keeps nothing."""
from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation

from .oracle import Source, ident


class DatapointError(Exception):
    pass


def _num(v):
    """A value as a Decimal when it reads as a number (RAW keeps every column as text), else the stripped string, else None."""
    if v is None:
        return None
    if isinstance(v, bool):
        return str(v)
    if isinstance(v, (int, float, Decimal)):
        return Decimal(str(v))
    t = str(v).strip()
    if t == "":
        return None
    try:
        return Decimal(t.replace(",", ""))
    except InvalidOperation:
        return t


def _json(v):
    if isinstance(v, Decimal):
        return float(v) if v != v.to_integral_value() else int(v)
    if isinstance(v, datetime):
        return v.replace(microsecond=0).isoformat()
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return v


def _iso(ts) -> str | None:
    if ts is None:
        return None
    if isinstance(ts, datetime):
        return ts.replace(microsecond=0).isoformat()
    return str(ts)[:19]


def _date(v) -> str | None:
    if v is None:
        return None
    if hasattr(v, "strftime"):
        return v.strftime("%Y-%m-%d")
    return str(v)[:10]


class DatapointReader:
    """control: the connection holding the RAW_* tables and FILE_REGISTRY. staging: the connection holding the stage 2
    models (defaults to control). The schemas are the owners; empty means the connection's own."""

    def __init__(self, control: Source, staging: Source | None, raw_schema: str, staging_schema: str, control_schema: str,
                 datasets: list, restricted: list | None = None, registry_table: str = "FILE_REGISTRY", to_utc=None):
        self.src = control
        self.stg = staging or control
        self.raw = ident(raw_schema) + "." if raw_schema else ""
        self.stg_schema = ident(staging_schema) + "." if staging_schema else ""
        self.ctl = ident(control_schema) + "." if control_schema else ""
        self.datasets = list(datasets or [])
        self.restricted = {str(c).upper() for c in (restricted or [])}
        self.registry = ident(registry_table or "FILE_REGISTRY")
        self.to_utc = to_utc or (lambda ts: ts)

    @property
    def available(self) -> bool:
        return bool(self.src is not None and self.src.available and self.datasets)

    @property
    def reason(self) -> str:
        if not self.datasets:
            return "no datasets configured (config/datasets.yml)"
        if self.src is None or not self.src.available:
            return getattr(self.src, "reason", "") or "I360_ORACLE_DSN not set"
        return ""

    def dataset(self, did: str):
        for d in self.datasets:
            if d.id == did:
                return d
        return None

    def describe(self) -> list[dict]:
        """The datasets without values: what may be searched and shown, and where versions come from."""
        return [{"id": d.id, "name": d.name, "pipeline": d.pipeline, "key": d.key, "search": d.search,
                 "measures": [m for m in d.measures if m not in self.restricted], "context": [c for c in d.context if c not in self.restricted],
                 "business_date": d.business_date, "now": {"table": d.now_table, "layer": d.now_layer} if d.now_table else None,
                 "versions": [{"table": v.table, "feed": v.feed, "kind": v.kind} for v in d.versions]} for d in self.datasets]

    # ------------------------------------------------------------------ queries
    def _cols(self, d) -> list[str]:
        return [c for c in d.columns if c not in self.restricted]

    def _q(self, src: Source, sql: str, binds: dict) -> list[dict]:
        if src is None or not src.available:
            raise DatapointError(getattr(src, "reason", "") or "connection not set")
        try:
            return src.query(sql, binds)
        except Exception as e:  # noqa: BLE001
            raise DatapointError(f"{type(e).__name__}: {str(e)[:200]}") from e

    def _where_key(self, d, key: dict, binds: dict) -> str:
        parts = []
        for c in d.key:
            if key.get(c) in (None, ""):
                raise DatapointError(f"the key needs {c}")
            binds[f"k_{c.lower()}"] = str(key[c]).strip()
            parts.append(f"TO_CHAR({c}) = :k_{c.lower()}")
        return " AND ".join(parts)

    def search(self, d, terms: dict, business_date: str | None, limit: int = 50) -> list[dict]:
        """Rows matching the given key or search columns on the business date: from the stage 2 table when it answers, else
        from the delivery table. Only key and search columns come back, never a value."""
        allowed = [c for c in list(d.key) + list(d.search) if c not in self.restricted]
        binds, parts = {}, []
        for c, v in (terms or {}).items():
            c = str(c).upper()
            if c in allowed and str(v or "").strip():
                binds[f"s_{c.lower()}"] = str(v).strip().upper()
                parts.append(f"UPPER(TO_CHAR({c})) = :s_{c.lower()}")
        if not parts:
            raise DatapointError("give at least one of " + ", ".join(allowed))
        if business_date:
            binds["bd"] = business_date
            parts.append(f"TRUNC({d.business_date}) = TO_DATE(:bd, 'YYYY-MM-DD')")
        cols = ", ".join(allowed + [d.business_date])
        n = max(1, min(int(limit or 50), 200))
        if d.now_table and self.stg is not None and self.stg.available:
            table, src = self.stg_schema + d.now_table, self.stg
        else:
            deliv = next((v for v in d.versions if v.kind == "delivery"), None)
            if deliv is None:
                raise DatapointError("no table to search")
            table, src = self.raw + deliv.table, self.src
        sql = f"SELECT DISTINCT {cols} FROM {table} WHERE {' AND '.join(parts)} ORDER BY {d.business_date} DESC FETCH FIRST {n} ROWS ONLY"
        rows = self._q(src, sql, binds)
        out = []
        for r in rows:
            u = {str(k).upper(): v for k, v in r.items()}
            out.append({**{c: _json(u.get(c)) for c in allowed}, "business_date": _date(u.get(d.business_date))})
        return out

    def versions(self, d, key: dict, business_date: str, backfill_dates: set | None = None) -> dict:
        """Every version the hub held of the key for the business date, oldest first, with what changed between them, and
        the row as it stands now. Each source table is read on its own; one that cannot be read is named in `sources`
        and the rest still answer."""
        cols = self._cols(d)
        meas = [m for m in d.measures if m in cols]
        ctx = [c for c in d.context if c in cols]
        rows, sources = [], []
        for v in d.versions:
            binds = {"bd": business_date}
            where = self._where_key(d, key, binds)
            op = "=" if v.kind == "delivery" else ">="
            sql = (f"SELECT {', '.join(cols + [d.business_date, 'FILE_REGISTRY_ID', 'FILE_ROW_NUMBER'])} FROM {self.raw + v.table} "
                   f"WHERE {where} AND TRUNC({d.business_date}) {op} TO_DATE(:bd, 'YYYY-MM-DD') ORDER BY FILE_REGISTRY_ID, FILE_ROW_NUMBER")
            try:
                got = self._q(self.src, sql, binds)
                sources.append({"table": v.table, "kind": v.kind, "feed": v.feed, "rows": len(got), "ok": True})
                for r in got:
                    u = {str(k).upper(): val for k, val in r.items()}
                    rows.append((v, u))
            except DatapointError as e:
                sources.append({"table": v.table, "kind": v.kind, "feed": v.feed, "rows": 0, "ok": False, "reason": str(e)})
        # the files behind the rows: when each finished loading, and its name
        reg = {}
        ids = sorted({int(u["FILE_REGISTRY_ID"]) for _, u in rows if u.get("FILE_REGISTRY_ID") not in (None, "")})
        if ids:
            binds = {f"r{i}": rid for i, rid in enumerate(ids[:500])}
            sql = (f"SELECT FILE_REGISTRY_ID, FILE_NAME, SRC_FILE_NAME, BUSINESS_DATE, STATUS, LOAD_END_TS, ARCHIVE_TS, RETRY_COUNT "
                   f"FROM {self.ctl + self.registry} WHERE FILE_REGISTRY_ID IN ({', '.join(':' + k for k in binds)})")
            try:
                for r in self._q(self.src, sql, binds):
                    u = {str(k).upper(): val for k, val in r.items()}
                    reg[int(u["FILE_REGISTRY_ID"])] = u
            except DatapointError as e:
                sources.append({"table": self.registry, "kind": "registry", "rows": 0, "ok": False, "reason": str(e)})
        # order by the moment the hub knew each row: the file's load end, else the row's business date at the end of its night
        def known(u):
            rid = u.get("FILE_REGISTRY_ID")
            r = reg.get(int(rid)) if rid not in (None, "") else None
            ts = (r or {}).get("LOAD_END_TS") or (r or {}).get("ARCHIVE_TS")
            if isinstance(ts, datetime):
                return self.to_utc(ts), True
            bd = _date(u.get(d.business_date)) or business_date
            return datetime.strptime(bd, "%Y-%m-%d") + timedelta(days=1), False
        ordered = sorted(rows, key=lambda t: (known(t[1])[0], int(t[1].get("FILE_REGISTRY_ID") or 0), int(t[1].get("FILE_ROW_NUMBER") or 0)))
        out, prev, seen_delivery = [], None, False
        due = datetime.strptime(business_date, "%Y-%m-%d") + timedelta(days=1, hours=12)   # a delivery known after noon the next day is late
        for v, u in ordered:
            at, exact = known(u)
            rid = int(u["FILE_REGISTRY_ID"]) if u.get("FILE_REGISTRY_ID") not in (None, "") else None
            r = reg.get(rid) or {}
            values = {m: _json(_num(u.get(m))) for m in meas}
            context = {c: _json(u.get(c)) for c in ctx}
            changes = []
            if prev is not None:
                for m in meas:
                    a, b = _num(prev.get(m)), _num(u.get(m))
                    if a != b:
                        changes.append({"column": m, "from": _json(a), "to": _json(b)})
            row_bd = _date(u.get(d.business_date)) or business_date
            adjustment = None
            adj = d.adjustment or {}
            if adj.get("type") and str(u.get(adj["type"]) or "").strip():
                old, new = u.get(adj.get("old") or ""), u.get(adj.get("new") or "")
                txt = lambda x: None if x in (None, "") else str(x).strip()  # noqa: E731
                o, n = txt(old), txt(new)
                no, nn = _num(o), _num(n)
                adjustment = {"type": str(u.get(adj["type"])).strip(), "from": o, "to": n,
                              "differs": (no != nn) if (no is not None and nn is not None) else (o != n) if (o is not None or n is not None) else False}
            if v.kind == "delivery":
                kind = "original" if not seen_delivery else "re-delivery"
                seen_delivery = True
            else:
                kind = ("correction" if changes or (adjustment and adjustment["differs"])
                        else ("change feed, no difference" if prev is not None else "change feed"))
            late = bool(exact and v.kind == "delivery" and at > due)
            backfill = bool(backfill_dates and row_bd in backfill_dates)
            out.append({"n": len(out) + 1, "kind": kind, "late": late, "backfill": backfill, "known_at": _iso(at), "known_at_exact": exact,
                        "row_business_date": row_bd, "feed": v.feed or r.get("FILE_NAME"), "table": v.table,
                        "file": {"registry_id": rid, "name": r.get("SRC_FILE_NAME") or r.get("FILE_NAME"), "status": r.get("STATUS"),
                                 "row": int(u["FILE_ROW_NUMBER"]) if u.get("FILE_ROW_NUMBER") not in (None, "") else None,
                                 "retry": r.get("RETRY_COUNT")},
                        "values": values, "context": context, "changes": changes, "adjustment": adjustment})
            prev = u
        now = None
        if d.now_table:
            binds = {"bd": business_date}
            try:
                where = self._where_key(d, key, binds)
                sql = f"SELECT {', '.join(meas + ctx)} FROM {self.stg_schema + d.now_table} WHERE {where} AND TRUNC({d.business_date}) = TO_DATE(:bd, 'YYYY-MM-DD')"
                got = self._q(self.stg, sql, binds)
                if got:
                    u = {str(k).upper(): val for k, val in got[0].items()}
                    now = {"table": d.now_table, "values": {m: _json(_num(u.get(m))) for m in meas}, "context": {c: _json(u.get(c)) for c in ctx},
                           "differs_from_latest": bool(out) and any(_num(u.get(m)) != _num(ordered[-1][1].get(m)) for m in meas)}
                else:
                    now = {"table": d.now_table, "values": None, "reason": "no row for the key on the business date"}
                sources.append({"table": d.now_table, "kind": "now", "rows": len(got), "ok": True})
            except DatapointError as e:
                sources.append({"table": d.now_table, "kind": "now", "rows": 0, "ok": False, "reason": str(e)})
        return {"dataset": d.id, "name": d.name, "pipeline": d.pipeline, "key": {c: str(key.get(c)) for c in d.key}, "business_date": business_date,
                "measures": meas, "context": ctx, "versions": out, "now": now, "sources": sources}
