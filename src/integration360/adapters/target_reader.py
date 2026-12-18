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
