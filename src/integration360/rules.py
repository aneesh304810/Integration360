"""The validator: are the rule files consistent with each other? Run before a
deploy (`integration360 validate`) and by the test suite. Every problem is one
line a person can act on; an empty list means the rules hold together."""
from __future__ import annotations

import re
from datetime import date

from .adapters.error_reader import VALID_CLASSES, load_taxonomy
from .adapters.schema_registry_reader import SchemaRegistryReader
from .config import Settings, settings

CHANNELS = ("file", "event", "api", "outbound")
SOURCES = ("loader", "dq", "dbt", "monitoring", "events", "submission", "gateway", "check")


def validate(s: Settings | None = None) -> list[str]:
    s = s or settings()
    problems: list[str] = []
    contracts = SchemaRegistryReader(None, s.schema_registry_file or "config/schema_registry.yml").contracts() if (s.schema_registry_file or True) else []
    by_iface = {c["interface"]: c for c in contracts}

    # ---- pipelines
    ids, dags = {}, {}
    claimed: dict[str, list[str]] = {}
    for p in s.pipelines:
        where = f"pipelines.yml [{p.id}]"
        if p.id in ids:
            problems.append(f"{where}: duplicate pipeline id")
        ids[p.id] = p
        dags.setdefault(p.dag_id, []).append(p.id)
        if p.channel not in CHANNELS:
            problems.append(f"{where}: channel must be one of {', '.join(CHANNELS)}, not '{p.channel}'")
        if p.sla and not re.fullmatch(r"\d{2}:\d{2}", p.sla):
            problems.append(f"{where}: sla must be HH:MM, not '{p.sla}'")
        if p.channel == "file" and not p.interfaces:
            problems.append(f"{where}: a file pipeline needs at least one interface")
        if p.channel == "event" and not p.topic:
            problems.append(f"{where}: an event pipeline needs a topic")
        if p.channel == "api" and not p.route:
            problems.append(f"{where}: an api pipeline needs a route")
        if p.channel == "outbound" and not p.loader:
            problems.append(f"{where}: an outbound pipeline needs a loader")
        if p.channel != "file" and p.interfaces:
            problems.append(f"{where}: only a file pipeline lists interfaces")
        for i in p.interfaces:
            claimed.setdefault(i.upper(), []).append(p.id)
            if by_iface and i.upper() not in by_iface:
                problems.append(f"{where}: interface {i} has no contract in schema_registry.yml")
        for m in p.staging:
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", m):
                problems.append(f"{where}: staging model '{m}' is not an identifier")
        for m in p.marts:
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?(@[A-Za-z_][A-Za-z0-9_]*)?", m):
                problems.append(f"{where}: mart '{m}' is not an identifier (TABLE or OWNER.TABLE, optionally @DATE_COLUMN)")
        for m in p.intermediate:
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?(@[A-Za-z_][A-Za-z0-9_]*)?", m):
                problems.append(f"{where}: intermediate table '{m}' is not an identifier (TABLE or OWNER.TABLE, optionally @DATE_COLUMN)")
        for m in p.restatements:
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?@[A-Za-z_][A-Za-z0-9_]*/[A-Za-z_][A-Za-z0-9_]*(/[A-Za-z_][A-Za-z0-9_]*)?(@(stage2|target))?", m):
                problems.append(f"{where}: restatement '{m}' must be TABLE@SYSTEM_START_COLUMN/BUSINESS_COLUMN[/SYSTEM_END_COLUMN], optionally @stage2 or @target (default stage2)")
    for i, owners in claimed.items():
        if len(owners) > 1:
            problems.append(f"interface {i} is claimed by more than one pipeline: {', '.join(owners)}")
    for i in by_iface:
        if i not in claimed:
            problems.append(f"schema_registry.yml [{i}]: no pipeline expects this interface; add it to one or it is never judged")

    # ---- contracts
    seen = set()
    for c in contracts:
        where = f"schema_registry.yml [{c['interface']}]"
        if c["interface"] in seen:
            problems.append(f"{where}: duplicate interface")
        seen.add(c["interface"])
        if not c.get("columns"):
            problems.append(f"{where}: no columns")
        if len(set(c["columns"])) != len(c["columns"]):
            problems.append(f"{where}: duplicate column names")
        for col in c["columns"]:
            if col in ("BUSINESS_DATE", "FILE_REGISTRY_ID", "FILE_ROW_NUMBER"):
                problems.append(f"{where}: {col} is a loader stamp, not a contract column")
        if not c.get("raw_table"):
            problems.append(f"{where}: no raw_table")
        pat = c.get("file_name_pattern") or ""
        if pat:
            try:
                rx = re.compile(pat)
                if not rx.groups:
                    problems.append(f"{where}: file_name_pattern has no capture group for the business date")
            except re.error as e:
                problems.append(f"{where}: file_name_pattern does not compile: {e}")
        if c.get("effective"):
            try:
                date.fromisoformat(c["effective"])
            except ValueError:
                problems.append(f"{where}: effective must be an ISO date, not '{c['effective']}'")
        for col, vals in (c.get("accepted_values") or {}).items():
            if col not in c["columns"]:
                problems.append(f"{where}: accepted_values names column {col}, which the contract does not have")
            if not vals:
                problems.append(f"{where}: accepted_values for {col} is empty")
    # two patterns must not claim the same file name
    pats = [(c["interface"], re.compile(c["file_name_pattern"])) for c in contracts if c.get("file_name_pattern")]
    for c in contracts:
        if not c.get("file_name_pattern"):
            continue
        sample = _sample(c["file_name_pattern"])
        if sample:
            hits = [i for i, rx in pats if rx.fullmatch(sample)]
            if len(hits) > 1:
                problems.append(f"schema_registry.yml: '{sample}' matches more than one contract: {', '.join(hits)} (the loader leaves such a file untouched)")

    # ---- taxonomy
    tax = load_taxonomy(s.taxonomy_file)
    codes = set()
    for t in tax:
        where = f"taxonomy.yml [{t.get('code')}]"
        key = (str(t.get("code")), str(t.get("source")))
        if key in codes:
            problems.append(f"{where}: duplicate code for source {t.get('source')}")
        codes.add(key)
        if t.get("cls") not in VALID_CLASSES:
            problems.append(f"{where}: cls must be one of {', '.join(VALID_CLASSES)}, not '{t.get('cls')}'")
        if t.get("source") not in SOURCES:
            problems.append(f"{where}: source must be one of {', '.join(SOURCES)}, not '{t.get('source')}'")
        if not t.get("meaning") or not t.get("fix"):
            problems.append(f"{where}: meaning and fix are both required")
    for must in ("FILE_NOT_FOUND", "FILE_EMPTY", "HEADER_REQUIRED", "HEADER_COUNT_MISMATCH", "HEADER_COLUMN_MISMATCH", "TRAILER_MISSING", "TRAILER_COUNT_INVALID",
                 "TRAILER_COUNT_MISMATCH", "ZERO_ROWS_NOT_ALLOWED", "RAW_COUNT_MISMATCH", "RAW_LOAD_FAILED", "ARCHIVE_FAILED", "QUARANTINE_MOVE_FAILED"):
        if (must, "loader") not in codes:
            problems.append(f"taxonomy.yml: the loader's code {must} has no row")

    # ---- rules
    r = s.rules
    th = r.get("thresholds") or {}
    for k, v in th.items():
        if not isinstance(v, (int, float)) or v < 0:
            problems.append(f"rules.yml thresholds.{k}: must be a number >= 0, not '{v}'")
    for k, v in (r.get("retention") or {}).items():
        if k not in ("events_days", "runs_days", "tests_days", "verdicts_days", "rollups_days", "alerts_days", "notes_days"):
            problems.append(f"rules.yml retention.{k}: not a retention key")
        elif not isinstance(v, (int, float)) or v < 0:
            problems.append(f"rules.yml retention.{k}: must be a number of days >= 0, not '{v}'")
    for d in (r.get("calendar") or {}).get("holidays") or []:
        try:
            date.fromisoformat(str(d)[:10])
        except ValueError:
            problems.append(f"rules.yml calendar.holidays: '{d}' is not an ISO date")
    for n in (r.get("calendar") or {}).get("weekend") or []:
        if str(n)[:3].upper() not in ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"):
            problems.append(f"rules.yml calendar.weekend: '{n}' is not a day name")
    for pat in r.get("sensitive_columns") or []:
        try:
            re.compile(str(pat))
        except re.error as e:
            problems.append(f"rules.yml sensitive_columns: '{pat}' does not compile: {e}")
    if not s.accounting_domains:
        problems.append("rules.yml accounting_domains: at least one domain must close like an accounting date")
    for p in s.pipelines:
        if p.domain.lower() not in s.accounting_domains and p.domain.lower() not in ("non-accounting",) and p.domain.lower() not in {str(d).lower() for d in r.get("domains") or []}:
            problems.append(f"pipelines.yml [{p.id}]: domain '{p.domain}' is neither an accounting domain nor Non-accounting; add it to rules.yml domains if it is new")
    le = (r.get("events") or {}).get("loader_events") or {}
    for k, v in le.items():
        if v not in ("success", "warning", "failed", "skipped", "running", ""):
            problems.append(f"rules.yml events.loader_events.{k}: status must be success, warning, failed, skipped or running, not '{v}'")
    try:
        from zoneinfo import ZoneInfo
        ZoneInfo(str(r.get("timezone") or s.timezone))
    except Exception:  # noqa: BLE001
        problems.append(f"rules.yml timezone: '{r.get('timezone') or s.timezone}' is not a known zone")
    return problems


def _sample(pattern: str) -> str | None:
    """A file name the pattern should match, with the date group filled: good enough to detect two patterns claiming one name."""
    s = pattern.strip("^$")
    s = s.replace(r"(\d{8})", "20261216").replace(r"\.", ".").replace(r"(\d+)", "20261216")
    return s if re.fullmatch(r"[A-Za-z0-9_.\-]+", s) else None
