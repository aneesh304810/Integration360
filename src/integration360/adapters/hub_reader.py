"""ADP-3 hub_reader: the hub's own exception store, which in this estate is the
staging layer's DQ stamps. For each staging model and date: how many rows, how
many held (DQ_STATUS_CD = 'FAIL'), and the reason codes with their counts. The
bad rows themselves are read only by registry id, row number and reason, joined
back to the RAW table on the loader's stamps, so a person can find each one in
the file. Identifiers are allowlisted; nothing from free text goes into SQL."""
from __future__ import annotations

from .oracle import Source, ident


class HubReader:
    def __init__(self, source: Source, schema: str = ""):
        self.src = source
        self.schema = ident(schema) + "." if schema else ""

    @property
    def available(self) -> bool:
        return self.src.available

    def held(self, model: str, business_date: str) -> dict:
        """{'model', 'business_date', 'total_rows', 'held_rows', 'reasons': [{'code', 'count'}]} or None when the model cannot be read."""
        try:
            m = self.schema + ident(model)
        except ValueError:
            return {"model": model, "business_date": business_date, "total_rows": None, "held_rows": None, "reasons": [], "error": "bad identifier"}
        tot = self.src.query(f"SELECT COUNT(*) AS total_rows, SUM(CASE WHEN DQ_STATUS_CD = 'FAIL' THEN 1 ELSE 0 END) AS held_rows FROM {m} "
                             f"WHERE BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD')", {"bd": business_date})
        reasons = self.src.query(f"SELECT DQ_FAIL_REASON_CDS AS code, COUNT(*) AS cnt FROM {m} WHERE DQ_STATUS_CD = 'FAIL' AND BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD') "
                                 f"GROUP BY DQ_FAIL_REASON_CDS ORDER BY cnt DESC", {"bd": business_date})
        t = tot[0] if tot else {}
        return {"model": model, "business_date": business_date, "total_rows": _int(t.get("total_rows")), "held_rows": _int(t.get("held_rows")),
                "reasons": [{"code": str(r.get("code") or ""), "count": _int(r.get("cnt"))} for r in reasons]}

    def bad_rows(self, stg: str, raw: str, business_date: str, cols: list[str], limit: int = 50) -> dict:
        s, r = self.schema + ident(stg), self.schema + ident(raw)
        cl = [ident(c) for c in cols][:12]
        sel = ", ".join(f"r.{c}" for c in cl)
        rows = self.src.query(
            f"SELECT r.FILE_ROW_NUMBER AS file_row_number, r.FILE_REGISTRY_ID AS file_registry_id, s.DQ_FAIL_REASON_CDS AS reason{', ' + sel if sel else ''} "
            f"FROM {s} s JOIN {r} r ON r.FILE_REGISTRY_ID = s.FILE_REGISTRY_ID AND r.FILE_ROW_NUMBER = s.FILE_ROW_NUMBER "
            f"WHERE s.DQ_STATUS_CD = 'FAIL' AND s.BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD') ORDER BY r.FILE_ROW_NUMBER FETCH FIRST {int(limit)} ROWS ONLY", {"bd": business_date})
        cnt = self.src.query(f"SELECT (SELECT COUNT(*) FROM {r} WHERE BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD')) AS total_rows, "
                             f"(SELECT COUNT(*) FROM {s} WHERE DQ_STATUS_CD = 'FAIL' AND BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD')) AS bad_rows FROM dual", {"bd": business_date})
        c = cnt[0] if cnt else {}
        return {"stg": stg.upper(), "raw": raw.upper(), "business_date": business_date, "total_rows": _int(c.get("total_rows")), "bad_rows": _int(c.get("bad_rows")), "rows": rows}


def _int(v):
    try:
        return int(v) if v is not None else None
    except (TypeError, ValueError):
        return None
