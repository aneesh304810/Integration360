"""The schema registry: the contract each interface promises, by version. Read
from a SCHEMA_REGISTRY table when there is one, else from a YAML file. Drift is
reported two ways: the RAW table's columns against the contract (the loader's
contract is the RAW table), and the accepted values a contract names against
the reason codes the DQ stamps carry (a new code from the provider is change
control, not a defect)."""
from __future__ import annotations

from pathlib import Path

import yaml

from ..config import ROOT
from .oracle import Source, qualified


class SchemaRegistryReader:
    def __init__(self, source: Source | None = None, file: str = ""):
        self.src, self.file = source, file
        self.reason = ""

    @property
    def available(self) -> bool:
        return bool(self.file) or bool(self.src and self.src.available)

    def contracts(self) -> list[dict]:
        if self.file:
            p = Path(self.file)
            if not p.is_absolute():
                p = ROOT / p
            if not p.exists():
                self.reason = "registry file not found"
                return []
            doc = yaml.safe_load(p.read_text()) or {}
            return [self._norm(c) for c in (doc.get("contracts") or [])]
        if not self.src:
            return []
        try:
            t = qualified("schema_registry")
        except ValueError:
            return []
        rows = self.src.query(f"SELECT INTERFACE_NAME, VERSION_NO, EFFECTIVE_DATE, RAW_TABLE, COLUMN_LIST, ACCEPTED_VALUES FROM {t} WHERE IS_CURRENT = 1 ORDER BY INTERFACE_NAME")
        out = []
        for r in rows:
            cols = str(r.get("column_list") or "")
            av = r.get("accepted_values")
            try:
                avd = yaml.safe_load(av) if isinstance(av, str) and av.strip() else (av or {})
            except yaml.YAMLError:
                avd = {}
            out.append(self._norm({"interface": r.get("interface_name"), "version": r.get("version_no"), "effective": r.get("effective_date"),
                                   "raw_table": r.get("raw_table"), "columns": [c.strip() for c in cols.split(",") if c.strip()], "accepted_values": avd}))
        return out

    @staticmethod
    def _norm(c: dict) -> dict:
        return {"interface": str(c.get("interface") or "").upper(), "version": c.get("version"), "effective": str(c.get("effective") or "")[:10],
                "raw_table": str(c.get("raw_table") or "").upper(), "columns": [str(x).upper() for x in (c.get("columns") or [])],
                "file_name_pattern": str(c.get("file_name_pattern") or ""), "allow_zero_rows": bool(c.get("allow_zero_rows")),
                "accepted_values": {str(k).upper(): [str(v) for v in vs] for k, vs in (c.get("accepted_values") or {}).items()}}


def drift(contract: dict, raw_columns: list[str]) -> dict | None:
    """Columns the RAW table has that the contract does not, and the other way round. None when they agree or nothing to compare."""
    if not raw_columns or not contract.get("columns"):
        return None
    have, want = set(c.upper() for c in raw_columns), set(contract["columns"])
    if have == want:
        return None
    return {"interface": contract["interface"], "version": contract.get("version"), "raw_table": contract.get("raw_table"),
            "missing_in_raw": sorted(want - have), "extra_in_raw": sorted(have - want)}


def unknown_codes(contract: dict, reasons: list[dict]) -> list[dict]:
    """DQ reason codes of the form NOT_IN_SET_<COLUMN>:<value> whose value the contract's accepted set does not name."""
    out = []
    for r in reasons:
        code = str(r.get("code") or "")
        for part in code.split(","):
            part = part.strip()
            if ":" in part and part.upper().startswith("NOT_IN_SET_"):
                col, val = part[len("NOT_IN_SET_"):].split(":", 1)
                allowed = contract.get("accepted_values", {}).get(col.upper())
                if allowed is not None and val not in allowed:
                    out.append({"interface": contract["interface"], "column": col.upper(), "value": val, "count": r.get("count")})
    return out


def configs_from_contracts(contracts: list[dict]) -> list[dict]:
    """FILE_SCHEMA_CONFIG-shaped rows from the registry, for when the control schema is not reachable."""
    return [{"file_name": c["interface"], "file_name_pattern": c.get("file_name_pattern") or "", "target_raw_table": c.get("raw_table") or "",
             "delivery_frequency": "DAILY", "has_trailer": True, "allow_zero_rows": bool(c.get("allow_zero_rows")), "is_active": 1}
            for c in contracts if c.get("interface")]
