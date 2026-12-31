"""ADP target_reader: a per-date row counter for a layer of tables, read-only. Used twice:

- stage 2's INT_* tables: one BUSINESS_DATE per row, so the count is rows WHERE date = the business date;
- the target layer (stage 3): current-state tables and views keyed by UPD_DATE and UPD_USER, with no business date,
  so the count is rows updated on or after the business date, optionally by the loading user, beside the table's total.

One number per table and business date, never a row value. No SQL joins it to anything; the reconciler lines the
counts up in memory."""
from __future__ import annotations

from .oracle import Source, ident


class TargetReader:
    def __init__(self, source: Source | None, schema: str = "", date_column: str = "BUSINESS_DATE", setting: str = "I360_TARGET_DSN",
                 mode: str = "equals", writer_column: str = "", writer: str = ""):
        self.src = source
        self.setting = setting
        self.schema = ident(schema) + "." if schema else ""
        self.date_column = ident(date_column or "BUSINESS_DATE")
        self.mode = "on_or_after" if str(mode).lower() in ("on_or_after", "since", ">=") else "equals"
        self.writer_column = ident(writer_column) if writer_column else ""
        self.writer = writer or ""

    @property
    def available(self) -> bool:
        return bool(self.src is not None and self.src.available)

    @property
    def reason(self) -> str:
        if self.src is None:
            return f"{self.setting} not set: counts off"
        return self.src.reason

    def _split(self, spec: str) -> tuple[str, str]:
        """'TABLE' or 'OWNER.TABLE', optionally '@DATE_COLUMN' for a table whose date column differs from the layer's."""
        table, _, col = str(spec).partition("@")
        return table.strip(), (ident(col.strip()) if col.strip() else self.date_column)

    def _name(self, table: str) -> str:
        parts = table.split(".")
        if len(parts) == 2:
            return ident(parts[0]) + "." + ident(parts[1])
        return self.schema + ident(table)

    def _where(self, date_col: str | None = None) -> tuple[str, bool]:
        col = date_col or self.date_column
        if self.mode == "equals":
            w = f"TRUNC({col}) = TO_DATE(:bd, 'YYYY-MM-DD')"
        else:
            w = f"TRUNC({col}) >= TO_DATE(:bd, 'YYYY-MM-DD')"
        if self.writer_column and self.writer:
            return w + f" AND {self.writer_column} = :writer", True
        return w, False

    def restated(self, specs, business_date: str) -> list[dict]:
        """[{'table', 'updated_column', 'business_column', 'rows'}]: rows the date's load changed (updated on the date) that belong to an
        earlier business date. A later file carrying corrected records for an old date lands here, not in the registry: the
        registry only sees a new file for a new date. spec: TABLE@UPDATED_COLUMN/BUSINESS_COLUMN."""
        out = []
        for spec in specs or ():
            try:
                table, _, cols = str(spec).partition("@")
                parts = [c.strip() for c in cols.split("/")]
                upd, biz = parts[0], parts[1] if len(parts) > 1 else ""
                sys_to = ident(parts[2]) if len(parts) > 2 and parts[2] else None      # bi-temporal: the system-time end of a superseded version
                name, upd, biz = self._name(table.strip()), ident(upd), ident(biz)
            except (ValueError, IndexError):
                out.append({"table": str(spec).upper(), "rows": None, "error": "bad identifier"})
                continue
            where = f"TRUNC({upd}) = TO_DATE(:bd, 'YYYY-MM-DD') AND TRUNC({biz}) < TO_DATE(:bd, 'YYYY-MM-DD')"
            binds = {"bd": business_date}
            if self.writer_column and self.writer:
                where += f" AND {self.writer_column} = :writer"; binds["writer"] = self.writer
            got = self.src.query(f"SELECT COUNT(*) AS cnt, MIN({biz}) AS earliest FROM {name} WHERE {where}", binds) if self.src else []
            if not got:
                out.append({"table": table.strip().upper(), "updated_column": upd, "business_column": biz, "rows": None, "error": self.src.reason if self.src else "no connection"})
                continue
            e = got[0].get("earliest")
            row = {"table": table.strip().upper(), "updated_column": upd, "business_column": biz, "rows": int(got[0].get("cnt") or 0),
                   "earliest": e.date().isoformat() if hasattr(e, "date") else (str(e)[:10] if e else None), "dates": [], "closed_versions": None}
            if sys_to:
                # a bi-temporal table keeps the superseded version with its system-time end: the versions this date's load closed are the
                # before-images of its restatements, still readable in the hub
                closed = self.src.query(f"SELECT COUNT(*) AS cnt FROM {name} WHERE TRUNC({sys_to}) = TO_DATE(:bd, 'YYYY-MM-DD') AND TRUNC({biz}) < TO_DATE(:bd, 'YYYY-MM-DD')", {"bd": business_date}) or []
                row["closed_versions"] = int(closed[0].get("cnt") or 0) if closed else None
                row["system_end_column"] = sys_to
            if row["rows"]:
                # which earlier business dates the load rewrote, and how many rows of each: the old dates are tagged with it
                per = self.src.query(f"SELECT TRUNC({biz}) AS bd, COUNT(*) AS cnt FROM {name} WHERE {where} GROUP BY TRUNC({biz}) ORDER BY TRUNC({biz})", binds) or []
                for p in per:
                    d = p.get("bd")
                    d = d.date().isoformat() if hasattr(d, "date") else (str(d)[:10] if d else None)
                    if d and p.get("cnt") is not None:
                        row["dates"].append({"business_date": d, "rows": int(p.get("cnt") or 0)})
            out.append(row)
        return out

    def counts(self, tables, business_date: str) -> list[dict]:
        """[{'table', 'rows', 'total'?}] for the date; rows is None when the table could not be read (the reason is kept).
        In on_or_after mode `total` is the table's whole row count, since a current-state table is not partitioned by date."""
        out = []
        for t in tables or ():
            try:
                table, date_col = self._split(str(t))
                name = self._name(table)
            except ValueError:
                out.append({"table": str(t).upper(), "rows": None, "error": "bad identifier"})
                continue
            where, with_writer = self._where(date_col)
            binds = {"bd": business_date}
            if with_writer:
                binds["writer"] = self.writer
            got = self.src.query(f"SELECT COUNT(*) AS cnt FROM {name} WHERE {where}", binds) if self.src else []
            if not got:
                out.append({"table": table.upper(), "rows": None, "error": self.src.reason if self.src else "no connection"})
                continue
            row = {"table": table.upper(), "rows": int(got[0].get("cnt") or 0)}
            if date_col != self.date_column:
                row["date_column"] = date_col      # only when the table names its own
            if self.mode == "on_or_after":
                tot = self.src.query(f"SELECT COUNT(*) AS cnt FROM {name}", {})
                row["total"] = int(tot[0].get("cnt") or 0) if tot else None
            out.append(row)
        return out

    def counts_between(self, spec: str, dates: list[str]) -> dict | None:
        """{business_date: rows} for one table over the dates, in one query, counted as `counts` does for a single date: rows of
        the date, or in on_or_after mode the rows updated on or after it. None when the table cannot be read."""
        if not self.src or not dates:
            return None
        try:
            table, col = self._split(str(spec))
            name = self._name(table)
        except ValueError:
            return None
        where, binds = f"{col} >= TO_DATE(:a, 'YYYY-MM-DD')", {"a": min(dates)}
        if self.mode == "equals":
            where += f" AND {col} < TO_DATE(:b, 'YYYY-MM-DD') + 1"; binds["b"] = max(dates)
        if self.writer_column and self.writer:
            where += f" AND {self.writer_column} = :writer"; binds["writer"] = self.writer
        rows = self.src.query(f"SELECT TRUNC({col}) AS bd, COUNT(*) AS cnt FROM {name} WHERE {where} GROUP BY TRUNC({col})", binds)
        if not rows and self.src.reason:
            return None
        per = {str(r["bd"])[:10]: int(r.get("cnt") or 0) for r in rows if r.get("bd")}
        if self.mode == "equals":
            return {d: per.get(d, 0) for d in dates}
        return {d: sum(n for k, n in per.items() if k >= d) for d in dates}
