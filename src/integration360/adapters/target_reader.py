"""ADP target_reader: the target layer (the marts) on its own connection, read-only. One number per table and
business date: how many rows landed. Never a row value. No SQL joins it to staging or RAW; the reconciler lines
the counts up in memory."""
from __future__ import annotations

from .oracle import Source, ident


class TargetReader:
    def __init__(self, source: Source | None, schema: str = "", date_column: str = "BUSINESS_DATE"):
        self.src = source
        self.schema = ident(schema) + "." if schema else ""
        self.date_column = ident(date_column or "BUSINESS_DATE")

    @property
    def available(self) -> bool:
        return bool(self.src is not None and self.src.available)

    @property
    def reason(self) -> str:
        if self.src is None:
            return "I360_TARGET_DSN not set: mart counts off"
        return self.src.reason

    def _name(self, table: str) -> str:
        parts = table.split(".")
        if len(parts) == 2:
            return ident(parts[0]) + "." + ident(parts[1])
        return self.schema + ident(table)

    def counts(self, tables, business_date: str) -> list[dict]:
        """[{'table', 'rows'}] for the date; rows is None when the table could not be read (the reason is kept)."""
        out = []
        for t in tables or ():
            try:
                name = self._name(str(t))
            except ValueError:
                out.append({"table": str(t).upper(), "rows": None, "error": "bad identifier"})
                continue
            got = self.src.query(f"SELECT COUNT(*) AS cnt FROM {name} WHERE {self.date_column} = TO_DATE(:bd, 'YYYY-MM-DD')", {"bd": business_date}) if self.src else []
            if got:
                out.append({"table": str(t).upper(), "rows": int(got[0].get("cnt") or 0)})
            else:
                out.append({"table": str(t).upper(), "rows": None, "error": self.src.reason if self.src else "no connection"})
        return out
