"""ADP-3 hub_reader: the hub's own exception store, which in this estate is the
staging layer's DQ stamps. For each staging model and date: how many rows, how
many held (DQ_STATUS_CD = 'FAIL'), and the reason codes with their counts. The
bad rows themselves are read only by registry id, row number and reason, joined
back to the RAW table on the loader's stamps, so a person can find each one in
the file. Identifiers are allowlisted; nothing from free text goes into SQL."""
from __future__ import annotations

import re

from .oracle import Source, ident

# Columns whose values identify a person or an account are never returned by the bad-rows sample, whatever is asked for.
# Matched against the catalog's column names: account and routing numbers, names, addresses, contact details, tax and
# national identifiers, passports, dates of birth, bank details, login identifiers. Codes, flags, amounts and dates of
# business events are fine. Keep this list wider than the catalog needs; a false refusal costs a click, a leak costs more.
SENSITIVE = re.compile(r"ACCOUNT_NUMBER|ACCT_NUM|ACCOUNT_NAME|DISPLAY_NAME|_NAME$|^NAME$|FIRST_NAME|LAST_NAME|MIDDLE_NAME|SURNAME|MAILING|SALUTATION|ADDRESS|"
                       r"POSTAL|POST_TOWN|CITY|EMAIL|PHONE|FAX|TAX_ID|TAXPAYER|TAX_IDENTIFICATION|TAX_ENTITY|NATIONAL_INSURANCE|PASSPORT|DATE_OF_BIRTH|"
                       r"BIRTH|DECEASED|IBAN|ROUTING|DESTINATION_ACCOUNT|SWIFT|BENEFICIARY|ORIGINATOR|LOGIN|SSO_KEY|GIIN|LEGAL_ENTITY_IDENTIFIER|HOUSEHOLD|"
                       r"REGISTERED_CHARITY|PENSION_FUND_REF|PAYER_|PAY_TO_RECIPIENT|RECIPIENT_|NARRATIVE|NOTES|REMARKS|EXPLANATION|JUSTIFICATION", re.I)


def sensitive():
    """The refused-column pattern from the rules file, else the built-in one."""
    from ..config import settings
    pats = settings().sensitive_columns
    if not pats:
        return SENSITIVE
    try:
        return re.compile("|".join(f"(?:{p})" for p in pats), re.I)
    except re.error:
        return SENSITIVE


class HubReader:
    def __init__(self, source: Source, schema: str = "", staging_schema: str | None = None, raw_schema: str | None = None,
                 staging_source: Source | None = None):
        """source: the control connection, where the RAW_* tables are. staging_source: the connection holding the STG_*
        models when they live on another database (defaults to the control connection). schema: the control-schema
        owner; the staging and RAW owners each default to it when not given. No SQL joins the two connections: when
        they differ, bad_rows reads the failed keys from staging and the RAW columns from control, and joins in memory."""
        self.src = source
        self.stg_src = staging_source or source
        self.same_connection = self.stg_src is self.src
        self.schema = ident(schema) + "." if schema else ""
        stg = staging_schema if staging_schema is not None else schema
        raw = raw_schema if raw_schema is not None else schema
        self.stg_schema = ident(stg) + "." if stg else ""
        self.raw_schema = ident(raw) + "." if raw else ""

    @property
    def available(self) -> bool:
        return self.stg_src.available

    def held(self, model: str, business_date: str) -> dict:
        """{'model', 'business_date', 'total_rows', 'held_rows', 'reasons': [{'code', 'count'}]} or None when the model cannot be read."""
        try:
            m = self.stg_schema + ident(model)
        except ValueError:
            return {"model": model, "business_date": business_date, "total_rows": None, "held_rows": None, "reasons": [], "error": "bad identifier"}
        tot = self.stg_src.query(f"SELECT COUNT(*) AS total_rows, SUM(CASE WHEN DQ_STATUS_CD = 'FAIL' THEN 1 ELSE 0 END) AS held_rows FROM {m} "
                             f"WHERE BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD')", {"bd": business_date})
        reasons = self.stg_src.query(f"SELECT DQ_FAIL_REASON_CDS AS code, COUNT(*) AS cnt FROM {m} WHERE DQ_STATUS_CD = 'FAIL' AND BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD') "
                                 f"GROUP BY DQ_FAIL_REASON_CDS ORDER BY cnt DESC", {"bd": business_date})
        t = tot[0] if tot else {}
        return {"model": model, "business_date": business_date, "total_rows": _int(t.get("total_rows")), "held_rows": _int(t.get("held_rows")),
                "reasons": [{"code": str(r.get("code") or ""), "count": _int(r.get("cnt"))} for r in reasons]}

    def held_between(self, model: str, from_bd: str, to_bd: str) -> dict | None:
        """{business_date: (total_rows, held_rows)} for a staging model over a window, in one query; None when it cannot be read."""
        try:
            m = self.stg_schema + ident(model)
        except ValueError:
            return None
        rows = self.stg_src.query(f"SELECT BUSINESS_DATE AS bd, COUNT(*) AS total_rows, SUM(CASE WHEN DQ_STATUS_CD = 'FAIL' THEN 1 ELSE 0 END) AS held_rows FROM {m} "
                                  f"WHERE BUSINESS_DATE BETWEEN TO_DATE(:a, 'YYYY-MM-DD') AND TO_DATE(:b, 'YYYY-MM-DD') GROUP BY BUSINESS_DATE", {"a": from_bd, "b": to_bd})
        if not rows and self.stg_src.reason:
            return None
        return {str(r["bd"])[:10]: (_int(r.get("total_rows")) or 0, _int(r.get("held_rows")) or 0) for r in rows if r.get("bd")}

    def bad_rows(self, stg: str, raw: str, business_date: str, cols: list[str], limit: int = 50) -> dict:
        s, r = self.stg_schema + ident(stg), self.raw_schema + ident(raw)
        cl = [ident(c) for c in cols][:12]
        refused = [c for c in cl if sensitive().search(c)]
        if refused:
            raise ValueError("column(s) carry identifying values and are never returned: " + ", ".join(refused))
        sel = ", ".join(f"r.{c}" for c in cl)
        if not self.same_connection:
            return self._bad_rows_two_connections(stg, raw, s, r, business_date, cl, limit)
        rows = self.src.query(
            f"SELECT r.FILE_ROW_NUMBER AS file_row_number, r.FILE_REGISTRY_ID AS file_registry_id, s.DQ_FAIL_REASON_CDS AS reason{', ' + sel if sel else ''} "
            f"FROM {s} s JOIN {r} r ON r.FILE_REGISTRY_ID = s.FILE_REGISTRY_ID AND r.FILE_ROW_NUMBER = s.FILE_ROW_NUMBER "
            f"WHERE s.DQ_STATUS_CD = 'FAIL' AND s.BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD') ORDER BY r.FILE_ROW_NUMBER FETCH FIRST {int(limit)} ROWS ONLY", {"bd": business_date})
        cnt = self.src.query(f"SELECT (SELECT COUNT(*) FROM {r} WHERE BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD')) AS total_rows, "
                             f"(SELECT COUNT(*) FROM {s} WHERE DQ_STATUS_CD = 'FAIL' AND BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD')) AS bad_rows FROM dual", {"bd": business_date})
        c = cnt[0] if cnt else {}
        return {"stg": stg.upper(), "raw": raw.upper(), "business_date": business_date, "total_rows": _int(c.get("total_rows")), "bad_rows": _int(c.get("bad_rows")), "rows": rows}

    def _bad_rows_two_connections(self, stg: str, raw: str, s: str, r: str, business_date: str, cl: list[str], limit: int) -> dict:
        """Staging and RAW on different databases: the failed keys come from staging, the RAW columns from control, joined here."""
        bd = {"bd": business_date}
        keys = self.stg_src.query(
            f"SELECT FILE_REGISTRY_ID AS file_registry_id, FILE_ROW_NUMBER AS file_row_number, DQ_FAIL_REASON_CDS AS reason FROM {s} "
            f"WHERE DQ_STATUS_CD = 'FAIL' AND BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD') ORDER BY FILE_REGISTRY_ID, FILE_ROW_NUMBER FETCH FIRST {int(limit)} ROWS ONLY", bd)
        rows = [{"file_row_number": _int(k.get("file_row_number")), "file_registry_id": _int(k.get("file_registry_id")), "reason": k.get("reason")} for k in keys]
        if rows and cl:
            by_reg: dict[int, list[int]] = {}
            for k in rows:
                by_reg.setdefault(k["file_registry_id"], []).append(k["file_row_number"])
            sel = ", ".join(cl)
            found: dict[tuple, dict] = {}
            for reg, nums in by_reg.items():
                binds = {"reg": reg}
                binds.update({f"n{i}": n for i, n in enumerate(nums)})
                placeholders = ", ".join(f":n{i}" for i in range(len(nums)))
                for rec in self.src.query(f"SELECT FILE_ROW_NUMBER AS file_row_number, {sel} FROM {r} WHERE FILE_REGISTRY_ID = :reg AND FILE_ROW_NUMBER IN ({placeholders})", binds):
                    found[(reg, _int(rec.get("file_row_number")))] = rec
            for k in rows:
                rec = found.get((k["file_registry_id"], k["file_row_number"])) or {}
                for c in cl:
                    k[c.lower()] = rec.get(c.lower())
        tot = self.src.query(f"SELECT COUNT(*) AS total_rows FROM {r} WHERE BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD')", bd)
        bad = self.stg_src.query(f"SELECT COUNT(*) AS bad_rows FROM {s} WHERE DQ_STATUS_CD = 'FAIL' AND BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD')", bd)
        return {"stg": stg.upper(), "raw": raw.upper(), "business_date": business_date, "total_rows": _int((tot[0] if tot else {}).get("total_rows")),
                "bad_rows": _int((bad[0] if bad else {}).get("bad_rows")), "rows": rows, "joined": "in memory"}


def _int(v):
    try:
        return int(v) if v is not None else None
    except (TypeError, ValueError):
        return None
