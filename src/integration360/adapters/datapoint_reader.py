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
    t = str(v).strip()
    if len(t) >= 10 and t[4] == "-" and t[7] == "-" and t[:4].isdigit():   # 2026-11-04, 2026-11-04T00:00:00
        return t[:10]
    digits = "".join(ch for ch in t if ch.isdigit())
    if len(digits) >= 8 and t[:8].isdigit():   # 20261104, 20261104123000
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return t[:10]


def _date8(business_date: str) -> str:
    return business_date.replace("-", "")[:8]


def _as_of_sql(col: str) -> str:
    """A text date column (RAW keeps every attribute as text) reduced to YYYYMMDD: 20261104, 2026-11-04 and 2026-11-04T00:00 all match."""
    return f"SUBSTR(REGEXP_REPLACE(TO_CHAR({col}), '[^0-9]', ''), 1, 8)"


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
                 "business_date": d.business_date, "as_of": d.as_of or None, "changed_at": d.changed_at or None,
                 "now": {"table": d.now_table, "layer": d.now_layer} if d.now_table else None,
                 "versions": [{"table": v.table, "feed": v.feed, "kind": v.kind} for v in d.versions]} for d in self.datasets]

    # ------------------------------------------------------------------ queries
    def _cols(self, d) -> list[str]:
        return [c for c in d.columns if c not in self.restricted]

    def _cols_for(self, d, v) -> list[str]:
        cols = self._cols(d)
        if v.kind == "change" and d.changed_at and d.changed_at not in cols and d.changed_at not in self.restricted:
            cols = cols + [d.changed_at]
        return cols

    def _where_change(self, d, business_date: str, binds: dict) -> str:
        """The change rows that are versions of the business date: by as-of date when the dataset has one (a key that recurs
        every day), else every change row delivered on or after the date (a key delivered once, such as a transaction)."""
        if d.as_of:
            binds["bd8"] = _date8(business_date)
            return f"{_as_of_sql(d.as_of)} = :bd8"
        binds["bd"] = business_date
        return f"TRUNC({d.business_date}) >= TO_DATE(:bd, 'YYYY-MM-DD')"

    def _registry(self, ids: list, sources: list) -> dict:
        reg = {}
        ids = sorted({int(i) for i in ids if i not in (None, "")})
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
        return reg

    def _known(self, reg: dict, u: dict, d, fallback_date: str):
        """When the hub knew a row: its file's load end, else the end of the row's business date's night."""
        rid = u.get("FILE_REGISTRY_ID")
        r = reg.get(int(rid)) if rid not in (None, "") else None
        ts = (r or {}).get("LOAD_END_TS") or (r or {}).get("ARCHIVE_TS")
        if isinstance(ts, datetime):
            return self.to_utc(ts), True
        bd = _date(u.get(d.business_date)) or fallback_date
        return datetime.strptime(bd, "%Y-%m-%d") + timedelta(days=1), False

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
        n = max(1, min(int(limit or 50), 200))
        if d.now_table and self.stg is not None and self.stg.available:
            table, src = self.stg_schema + d.now_table, self.stg
        else:
            deliv = next((v for v in d.versions if v.kind == "delivery"), None)
            if deliv is None:
                raise DatapointError("no table to search")
            table, src = self.raw + deliv.table, self.src
        if business_date:
            cols = ", ".join(allowed + [d.business_date])
            sql = f"SELECT DISTINCT {cols} FROM {table} WHERE {' AND '.join(parts)} ORDER BY {d.business_date} DESC FETCH FIRST {n} ROWS ONLY"
        else:   # across every date: one row per key, with the span of dates it was seen on
            g = ", ".join(allowed)
            sql = (f"SELECT {g}, MIN({d.business_date}) AS FIRST_SEEN, MAX({d.business_date}) AS LAST_SEEN, COUNT(DISTINCT TRUNC({d.business_date})) AS DATES_SEEN "
                   f"FROM {table} WHERE {' AND '.join(parts)} GROUP BY {g} ORDER BY LAST_SEEN DESC FETCH FIRST {n} ROWS ONLY")
        rows = self._q(src, sql, binds)
        out = []
        for r in rows:
            u = {str(k).upper(): v for k, v in r.items()}
            row = {**{c: _json(u.get(c)) for c in allowed}, "business_date": _date(u.get(d.business_date)) or _date(u.get("LAST_SEEN"))}
            if not business_date:
                row.update({"first_seen": _date(u.get("FIRST_SEEN")), "last_seen": _date(u.get("LAST_SEEN")), "dates_seen": int(u.get("DATES_SEEN") or 0) or None})
            out.append(row)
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
            binds = {}
            where = self._where_key(d, key, binds)
            if v.kind == "delivery":
                binds["bd"] = business_date
                when = f"TRUNC({d.business_date}) = TO_DATE(:bd, 'YYYY-MM-DD')"
            else:
                when = self._where_change(d, business_date, binds)
            sql = (f"SELECT {', '.join(self._cols_for(d, v) + [d.business_date, 'FILE_REGISTRY_ID', 'FILE_ROW_NUMBER'])} FROM {self.raw + v.table} "
                   f"WHERE {where} AND {when} ORDER BY FILE_REGISTRY_ID, FILE_ROW_NUMBER")
            try:
                got = self._q(self.src, sql, binds)
                sources.append({"table": v.table, "kind": v.kind, "feed": v.feed, "rows": len(got), "ok": True})
                for r in got:
                    u = {str(k).upper(): val for k, val in r.items()}
                    rows.append((v, u))
            except DatapointError as e:
                sources.append({"table": v.table, "kind": v.kind, "feed": v.feed, "rows": 0, "ok": False, "reason": str(e)})
        # a change row of a dataset with an as-of date is kept only when it is a record of this date (the SQL already says so;
        # a source that ignores the clause, or a stored as-of in another shape, is caught here)
        if d.as_of:
            rows = [(v, u) for v, u in rows if v.kind != "change" or _date(u.get(d.as_of)) in (None, business_date)]
        # the files behind the rows: when each finished loading, and its name
        reg = self._registry([u.get("FILE_REGISTRY_ID") for _, u in rows], sources)
        # order by the moment the hub knew each row: the file's load end, else the row's business date at the end of its night
        known = lambda u: self._known(reg, u, d, business_date)  # noqa: E731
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
            changed_on = _date(u.get(d.changed_at)) if (d.changed_at and v.kind == "change") else None
            out.append({"n": len(out) + 1, "kind": kind, "late": late, "backfill": backfill, "known_at": _iso(at), "known_at_exact": exact,
                        "row_business_date": row_bd, "as_of": _date(u.get(d.as_of)) if d.as_of else None, "changed_on": changed_on,
                        "feed": v.feed or r.get("FILE_NAME"), "table": v.table,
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
                "measures": meas, "context": ctx, "as_of": d.as_of or None, "versions": out, "now": now, "sources": sources}

    # ------------------------------------------------------------------ one key across every date
    def history(self, d, key: dict, limit: int = 120) -> dict:
        """Every business date the hub holds the key on, newest first: the original delivery's values, how many change rows
        landed on that record and whether any moved a value, the latest values, and the stage 2 row now. The frame for
        picking a date; the versions call then tells the whole story of one date."""
        cols = self._cols(d)
        meas = [m for m in d.measures if m in cols]
        n = max(1, min(int(limit or 120), 400))
        sources, deliv_rows, change_rows, now_rows = [], [], [], []
        for v in d.versions:
            binds = {}
            where = self._where_key(d, key, binds)
            sel = ", ".join(self._cols_for(d, v) + [d.business_date, "FILE_REGISTRY_ID", "FILE_ROW_NUMBER"])
            if v.kind == "delivery":
                sql = f"SELECT {sel} FROM {self.raw + v.table} WHERE {where} ORDER BY {d.business_date} DESC, FILE_REGISTRY_ID, FILE_ROW_NUMBER FETCH FIRST {n} ROWS ONLY"
            else:
                sql = f"SELECT {sel} FROM {self.raw + v.table} WHERE {where} ORDER BY FILE_REGISTRY_ID, FILE_ROW_NUMBER FETCH FIRST {n * 20} ROWS ONLY"
            try:
                got = self._q(self.src, sql, binds)
                sources.append({"table": v.table, "kind": v.kind, "feed": v.feed, "rows": len(got), "ok": True})
                for r in got:
                    u = {str(k).upper(): val for k, val in r.items()}
                    (deliv_rows if v.kind == "delivery" else change_rows).append((v, u))
            except DatapointError as e:
                sources.append({"table": v.table, "kind": v.kind, "feed": v.feed, "rows": 0, "ok": False, "reason": str(e)})
        if d.now_table:
            binds = {}
            try:
                where = self._where_key(d, key, binds)
                sql = f"SELECT {', '.join(meas + [d.business_date])} FROM {self.stg_schema + d.now_table} WHERE {where} ORDER BY {d.business_date} DESC FETCH FIRST {n} ROWS ONLY"
                got = self._q(self.stg, sql, binds)
                now_rows = [{str(k).upper(): val for k, val in r.items()} for r in got]
                sources.append({"table": d.now_table, "kind": "now", "rows": len(got), "ok": True})
            except DatapointError as e:
                sources.append({"table": d.now_table, "kind": "now", "rows": 0, "ok": False, "reason": str(e)})
        reg = self._registry([u.get("FILE_REGISTRY_ID") for _, u in deliv_rows + change_rows], sources)
        # the record each change row belongs to: its as-of date, else the latest delivery on or before the file's date
        deliv_dates = sorted({_date(u.get(d.business_date)) for _, u in deliv_rows if _date(u.get(d.business_date))})
        def record_of(u):
            if d.as_of:
                return _date(u.get(d.as_of))
            bd = _date(u.get(d.business_date))
            before = [x for x in deliv_dates if bd is None or x <= bd]
            return before[-1] if before else (deliv_dates[0] if deliv_dates else bd)
        by = {}
        for v, u in deliv_rows:
            bd = _date(u.get(d.business_date))
            if bd:
                by.setdefault(bd, {"deliveries": [], "changes": []})["deliveries"].append(u)
        for v, u in change_rows:
            rd = record_of(u)
            if rd:
                by.setdefault(rd, {"deliveries": [], "changes": []})["changes"].append(u)
        nows = {}
        for u in now_rows:
            bd = _date(u.get(d.business_date))
            if bd and bd not in nows:
                nows[bd] = u
        out = []
        for bd in sorted(set(by) | set(nows), reverse=True)[:n]:
            g = by.get(bd) or {"deliveries": [], "changes": []}
            ordered = sorted(g["deliveries"] + g["changes"], key=lambda u: (self._known(reg, u, d, bd)[0], int(u.get("FILE_REGISTRY_ID") or 0), int(u.get("FILE_ROW_NUMBER") or 0)))
            vals = lambda u: {m: _json(_num(u.get(m))) for m in meas}  # noqa: E731
            corrections, prev = 0, None
            for u in ordered:
                if prev is not None and any(_num(prev.get(m)) != _num(u.get(m)) for m in meas):
                    corrections += 1
                prev = u
            first, last = (ordered[0] if ordered else None), (ordered[-1] if ordered else None)
            known_last = self._known(reg, last, d, bd) if last else (None, False)
            nw = nows.get(bd)
            files = []
            for u in ordered:
                rid = u.get("FILE_REGISTRY_ID")
                r = reg.get(int(rid)) if rid not in (None, "") else None
                nm = (r or {}).get("SRC_FILE_NAME") or (r or {}).get("FILE_NAME")
                if nm and nm not in files:
                    files.append(nm)
            out.append({"business_date": bd, "delivered": bool(g["deliveries"]), "versions": len(ordered), "changes": len(g["changes"]), "corrections": corrections,
                        "original": vals(first) if first else None, "latest": vals(last) if last else None, "latest_known_at": _iso(known_last[0]) if last else None,
                        "now": vals(nw) if nw else None,
                        "now_differs": bool(nw and last and any(_num(nw.get(m)) != _num(last.get(m)) for m in meas)),
                        "files": files[:6]})
        return {"dataset": d.id, "name": d.name, "pipeline": d.pipeline, "key": {c: str(key.get(c)) for c in d.key}, "measures": meas,
                "as_of": d.as_of or None, "dates": out,
                "summary": {"dates": len(out), "corrected": sum(1 for x in out if x["corrections"]), "now_differs": sum(1 for x in out if x["now_differs"]),
                            "first": out[-1]["business_date"] if out else None, "last": out[0]["business_date"] if out else None},
                "sources": sources}

    # ------------------------------------------------------------------ what changed on a date
    def changed(self, d, business_date: str, scope: str = "delivered", limit: int = 200) -> dict:
        """The records a change file moved. scope delivered: the change rows in the files of the business date, each against the
        version the hub held before it. scope record: the records OF the business date that any later file corrected (datasets
        with an as-of date). Only rows where a value moved, or the file states an adjustment, come back."""
        cols = self._cols(d)
        meas = [m for m in d.measures if m in cols]
        ctx = [c for c in d.context if c in cols]
        n = max(1, min(int(limit or 200), 500))
        sources = []
        change = next((v for v in d.versions if v.kind == "change"), None)
        deliv = next((v for v in d.versions if v.kind == "delivery"), None)
        if change is None:
            return {"dataset": d.id, "name": d.name, "pipeline": d.pipeline, "business_date": business_date, "scope": scope, "measures": meas, "rows": [],
                    "counts": {"read": 0, "changed": 0, "unchanged": 0}, "sources": [], "reason": "this record has no change feed"}
        if scope == "record" and not d.as_of:
            scope = "delivered"
        binds = {}
        if scope == "record":
            binds["bd8"] = _date8(business_date)
            when = f"{_as_of_sql(d.as_of)} = :bd8"
        else:
            binds["bd"] = business_date
            when = f"TRUNC({d.business_date}) = TO_DATE(:bd, 'YYYY-MM-DD')"
        sel = ", ".join(self._cols_for(d, change) + [d.business_date, "FILE_REGISTRY_ID", "FILE_ROW_NUMBER"])
        sql = f"SELECT {sel} FROM {self.raw + change.table} WHERE {when} ORDER BY FILE_REGISTRY_ID, FILE_ROW_NUMBER FETCH FIRST {n} ROWS ONLY"
        try:
            got = self._q(self.src, sql, binds)
            sources.append({"table": change.table, "kind": "change", "feed": change.feed, "rows": len(got), "ok": True})
        except DatapointError as e:
            return {"dataset": d.id, "name": d.name, "pipeline": d.pipeline, "business_date": business_date, "scope": scope, "measures": meas, "rows": [],
                    "counts": {"read": 0, "changed": 0, "unchanged": 0}, "sources": [{"table": change.table, "kind": "change", "rows": 0, "ok": False, "reason": str(e)}]}
        rows = [{str(k).upper(): val for k, val in r.items()} for r in got]
        if scope == "record":
            rows = [u for u in rows if _date(u.get(d.as_of)) in (None, business_date)]
        else:
            rows = [u for u in rows if _date(u.get(d.business_date)) in (None, business_date)]
        keyof = lambda u: tuple(str(u.get(c) if u.get(c) is not None else "").strip() for c in d.key)  # noqa: E731
        recs = {}
        for u in rows:
            rd = _date(u.get(d.as_of)) if d.as_of else None
            recs.setdefault((keyof(u), rd), []).append(u)
        # the versions the hub held before each change row: the record's delivery and the change rows that came before this date
        prior = {}
        if recs and deliv is not None:
            items = list(recs)[:n]
            for part in range(0, len(items), 100):
                chunk = items[part:part + 100]
                b, ors = {}, []
                for i, (k, rd) in enumerate(chunk):
                    terms = []
                    for j, c in enumerate(d.key):
                        b[f"k{i}_{j}"] = k[j]
                        terms.append(f"TO_CHAR({c}) = :k{i}_{j}")
                    if rd and d.as_of:
                        b[f"d{i}"] = rd
                        terms.append(f"TRUNC({d.business_date}) = TO_DATE(:d{i}, 'YYYY-MM-DD')")
                    ors.append("(" + " AND ".join(terms) + ")")
                sel_d = ", ".join(self._cols_for(d, deliv) + [d.business_date, "FILE_REGISTRY_ID", "FILE_ROW_NUMBER"])
                sql = f"SELECT {sel_d} FROM {self.raw + deliv.table} WHERE {' OR '.join(ors)} ORDER BY {d.business_date} DESC, FILE_REGISTRY_ID, FILE_ROW_NUMBER"
                try:
                    for r in self._q(self.src, sql, b):
                        u = {str(kk).upper(): val for kk, val in r.items()}
                        prior.setdefault((keyof(u), _date(u.get(d.as_of)) if d.as_of else None), []).append(("delivery", u))
                    if part == 0:
                        sources.append({"table": deliv.table, "kind": "delivery", "feed": deliv.feed, "rows": len(prior), "ok": True})
                except DatapointError as e:
                    sources.append({"table": deliv.table, "kind": "delivery", "feed": deliv.feed, "rows": 0, "ok": False, "reason": str(e)})
                    break
                # earlier change rows of the same records
                b2 = dict(b)
                b2["bd"] = business_date
                sql = (f"SELECT {sel} FROM {self.raw + change.table} WHERE ({' OR '.join(ors)}) AND TRUNC({d.business_date}) < TO_DATE(:bd, 'YYYY-MM-DD') "
                       f"ORDER BY FILE_REGISTRY_ID, FILE_ROW_NUMBER FETCH FIRST 5000 ROWS ONLY")
                try:
                    for r in self._q(self.src, sql, b2):
                        u = {str(kk).upper(): val for kk, val in r.items()}
                        if (_date(u.get(d.business_date)) or "") < business_date:
                            prior.setdefault((keyof(u), _date(u.get(d.as_of)) if d.as_of else None), []).append(("change", u))
                except DatapointError as e:
                    sources.append({"table": change.table, "kind": "change-prior", "rows": 0, "ok": False, "reason": str(e)})
        reg = self._registry([u.get("FILE_REGISTRY_ID") for u in rows] + [u.get("FILE_REGISTRY_ID") for lst in prior.values() for _, u in lst], sources)
        out, unchanged = [], 0
        for (k, rd), lst in recs.items():
            # for a transaction (no as-of) the record's delivery is the latest one at or before the change
            cands = prior.get((k, rd)) or ([] if d.as_of else [x for kk, lst2 in prior.items() if kk[0] == k for x in lst2])
            cands = sorted(cands, key=lambda t: (self._known(reg, t[1], d, business_date)[0], int(t[1].get("FILE_REGISTRY_ID") or 0), int(t[1].get("FILE_ROW_NUMBER") or 0)))
            prev = cands[-1] if cands else None
            for u in sorted(lst, key=lambda u: (int(u.get("FILE_REGISTRY_ID") or 0), int(u.get("FILE_ROW_NUMBER") or 0))):
                changes = []
                if prev is not None:
                    for m in meas:
                        a, bb = _num(prev[1].get(m)), _num(u.get(m))
                        if a != bb:
                            changes.append({"column": m, "from": _json(a), "to": _json(bb)})
                adjustment = None
                adj = d.adjustment or {}
                if adj.get("type") and str(u.get(adj["type"]) or "").strip():
                    o, nn = u.get(adj.get("old") or ""), u.get(adj.get("new") or "")
                    adjustment = {"type": str(u.get(adj["type"])).strip(), "from": _json(_num(o)), "to": _json(_num(nn)), "differs": _num(o) != _num(nn)}
                rid = int(u["FILE_REGISTRY_ID"]) if u.get("FILE_REGISTRY_ID") not in (None, "") else None
                r = reg.get(rid) or {}
                at, exact = self._known(reg, u, d, business_date)
                if changes or (adjustment and adjustment["differs"]):
                    out.append({"key": {c: k[j] for j, c in enumerate(d.key)}, "record_date": rd or (_date(prev[1].get(d.business_date)) if prev else None),
                                "file_date": _date(u.get(d.business_date)), "known_at": _iso(at), "known_at_exact": exact,
                                "changed_on": _date(u.get(d.changed_at)) if d.changed_at else None,
                                "file": {"registry_id": rid, "name": r.get("SRC_FILE_NAME") or r.get("FILE_NAME"), "row": int(u["FILE_ROW_NUMBER"]) if u.get("FILE_ROW_NUMBER") not in (None, "") else None},
                                "prior": None if prev is None else {"kind": prev[0], "file_date": _date(prev[1].get(d.business_date))},
                                "changes": changes, "adjustment": adjustment, "context": {c: _json(u.get(c)) for c in ctx},
                                "values": {m: _json(_num(u.get(m))) for m in meas}})
                else:
                    unchanged += 1
                prev = ("change", u)
        out.sort(key=lambda x: (x["known_at"] or "", x["file"]["registry_id"] or 0, x["file"]["row"] or 0))
        return {"dataset": d.id, "name": d.name, "pipeline": d.pipeline, "business_date": business_date, "scope": scope, "measures": meas, "key_columns": list(d.key),
                "rows": out, "counts": {"read": len(rows), "changed": len(out), "unchanged": unchanged, "records": len(recs), "truncated": len(got) >= n}, "sources": sources}
