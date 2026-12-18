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
    def __init__(self, source: Source, schema: str = "", staging_schema: str | None = None, raw_schema: str | None = None):
        """schema: the control-schema owner. The STG_* models live in the dbt target's schema and the RAW_* tables in
        the loader's; each defaults to the control schema when not given."""
        self.src = source
        self.schema = ident(schema) + "." if schema else ""
        stg = staging_schema if staging_schema is not None else schema
        raw = raw_schema if raw_schema is not None else schema
        self.stg_schema = ident(stg) + "." if stg else ""
        self.raw_schema = ident(raw) + "." if raw else ""

    @property
    def available(self) -> bool:
        return self.src.available

    def held(self, model: str, business_date: str) -> dict:
        """{'model', 'business_date', 'total_rows', 'held_rows', 'reasons': [{'code', 'count'}]} or None when the model cannot be read."""
        try:
            m = self.stg_schema + ident(model)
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
        s, r = self.stg_schema + ident(stg), self.raw_schema + ident(raw)
        cl = [ident(c) for c in cols][:12]
        refused = [c for c in cl if sensitive().search(c)]
        if refused:
            raise ValueError("column(s) carry identifying values and are never returned: " + ", ".join(refused))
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
