"""ADP-8 error_reader and the error taxonomy (UI-9): every code the estate can
raise, which class it belongs to, what it means and what fixes it. Three classes,
as the hub design states them: reject the file, hold the row, raise the exception;
plus the technical class for the platform itself."""
from __future__ import annotations

TAXONOMY = [
    # loader: the file boundary
    {"code": "FILE_NOT_FOUND", "source": "loader", "cls": "reject", "meaning": "The claimed file is no longer in landing.", "fix": "Provider resends, or restore the file at the expected path."},
    {"code": "FILE_EMPTY", "source": "loader", "cls": "reject", "meaning": "The file has no usable rows.", "fix": "Provider resends."},
    {"code": "HEADER_REQUIRED", "source": "loader", "cls": "reject", "meaning": "The configuration says no header; the loader needs one.", "fix": "Fix FILE_SCHEMA_CONFIG."},
    {"code": "HEADER_COUNT_MISMATCH", "source": "loader", "cls": "reject", "meaning": "Header column count differs from the RAW table.", "fix": "Contract change: version the RAW table, or provider resends in the agreed layout."},
    {"code": "HEADER_COLUMN_MISMATCH", "source": "loader", "cls": "reject", "meaning": "A RAW column is missing from the header.", "fix": "Contract change, or provider resends."},
    {"code": "TRAILER_MISSING", "source": "loader", "cls": "reject", "meaning": "No trailer row.", "fix": "Provider resends."},
    {"code": "TRAILER_COUNT_INVALID", "source": "loader", "cls": "reject", "meaning": "The trailer count is not a number.", "fix": "Provider resends."},
    {"code": "TRAILER_COUNT_MISMATCH", "source": "loader", "cls": "reject", "meaning": "Trailer count differs from the data rows: the file is incomplete or over-delivered.", "fix": "Provider resends the complete file."},
    {"code": "ZERO_ROWS_NOT_ALLOWED", "source": "loader", "cls": "reject", "meaning": "An empty data set where rows are required.", "fix": "Confirm with the provider whether an empty day is real; resend or allow zero rows for this interface."},
    {"code": "RAW_COUNT_MISMATCH", "source": "loader", "cls": "technical", "meaning": "Rows loaded differ from rows validated; the load was rolled back.", "fix": "Retry the load; investigate the RAW table if it recurs."},
    {"code": "RAW_LOAD_FAILED", "source": "loader", "cls": "technical", "meaning": "A technical failure during the RAW insert; nothing committed.", "fix": "Retry once the cause (space, lock, encoding) is cleared; verify RAW_ROW_COUNT is null before retrying."},
    {"code": "ARCHIVE_FAILED", "source": "loader", "cls": "technical", "meaning": "RAW committed but the file could not be moved to the archive.", "fix": "Rerun: archive-only recovery moves the file and loads nothing."},
    {"code": "QUARANTINE_MOVE_FAILED", "source": "loader", "cls": "technical", "meaning": "Validation failed and the file could not be moved to quarantine either.", "fix": "Fix folder permissions; the registry already carries the original validation error."},
    # staging DQ: the row boundary
    {"code": "MISSING_*", "source": "dq", "cls": "hold", "meaning": "A required column is null; the row is held in staging with the reason.", "fix": "Reference data or a later delivery fills it; the row replays. If the provider never sends it, a contract conversation."},
    {"code": "NOT_IN_SET_*", "source": "dq", "cls": "hold", "meaning": "A code the mapping does not know.", "fix": "Data owner adds the mapping under change control; the rows replay."},
    {"code": "DUPLICATE_KEY", "source": "dq", "cls": "hold", "meaning": "The same business key twice, usually an amendment.", "fix": "Extend the dedupe key to the amendment sequence, or choose the later row."},
    {"code": "NOT_FOUND_*", "source": "dq", "cls": "hold", "meaning": "A referenced entity is not loaded yet (account, instrument).", "fix": "The referenced feed lands; the rows replay."},
    # dbt and checks
    {"code": "dbt_test:fail", "source": "dbt", "cls": "hold", "meaning": "A model test failed (unique, not_null, relationships, accepted_values); the model did not publish.", "fix": "Fix the data or the key; rerun the model for the date."},
    {"code": "dbt_model:error", "source": "dbt", "cls": "technical", "meaning": "A model failed to build.", "fix": "Read the error line; rerun after the fix."},
    {"code": "dbt_freshness:error", "source": "dbt", "cls": "technical", "meaning": "A source is older than its contract allows.", "fix": "Check the loader for the source's interface; the file is late or missing."},
    {"code": "anomaly", "source": "monitoring", "cls": "exception", "meaning": "A total moved outside its usual range; the data is valid by the rules but suspect by the business.", "fix": "Raise the business exception; the platform corrects it and the correction arrives as an amendment."},
    # events
    {"code": "GAP", "source": "events", "cls": "hold", "meaning": "A sequence gap keeps a box open.", "fix": "Wait for the missing event, or close by hand after the provider confirms."},
    {"code": "NOT_FOUND", "source": "events", "cls": "hold", "meaning": "The pull found no current state for a key.", "fix": "Investigate above the delete rate; otherwise a legitimate delete."},
    # outbound and api
    {"code": "REJECTED", "source": "submission", "cls": "hold", "meaning": "The provider rejected rows of a submission.", "fix": "Correct the rows and resubmit; the accepted rows stand."},
    {"code": "STATUS_UNRESOLVED", "source": "submission", "cls": "technical", "meaning": "No status from the provider after the expected time.", "fix": "The poller keeps asking; escalate to the provider when the age passes the SLA."},
    {"code": "400", "source": "gateway", "cls": "reject", "meaning": "The caller sent something outside the contract (unknown status, bad schema).", "fix": "Contract conversation with the caller; the poll settles the submission's true status."},
    {"code": "401", "source": "gateway", "cls": "technical", "meaning": "The caller's token was missing or expired; the gateway refused before the hub saw the call.", "fix": "Credential rotation on the caller side; the poll settles the submission's true status."},
    {"code": "403", "source": "gateway", "cls": "technical", "meaning": "The caller is not entitled to the route.", "fix": "Entitlement change through the gateway owner."},
    {"code": "422", "source": "gateway", "cls": "reject", "meaning": "The body failed schema validation at the gateway.", "fix": "Contract conversation with the caller; nothing reached the hub."},
    {"code": "409", "source": "gateway", "cls": "reject", "meaning": "An illegal state transition (a terminal status moved backwards).", "fix": "Ignore the late notification; the terminal state stands."},
    {"code": "5xx", "source": "gateway", "cls": "technical", "meaning": "The hub's endpoint failed.", "fix": "Platform incident; the poller recovers the status."},
]


BUILTIN = TAXONOMY
VALID_CLASSES = ("reject", "hold", "exception", "technical")


def load_taxonomy(path: str | None = None) -> list[dict]:
    """The taxonomy file when it exists (config/taxonomy.yml by default), else the built-in list."""
    from pathlib import Path

    import yaml

    from ..config import ROOT, settings
    p = Path(path or settings().taxonomy_file)
    if not p.is_absolute():
        p = ROOT / p
    if not p.exists():
        return BUILTIN
    doc = yaml.safe_load(p.read_text()) or {}
    rows = [dict(r) for r in (doc.get("codes") or []) if isinstance(r, dict) and r.get("code")]
    return rows or BUILTIN


def current() -> list[dict]:
    global TAXONOMY
    try:
        TAXONOMY = load_taxonomy()
    except Exception:  # noqa: BLE001  (an unreadable file must not take the taxonomy away)
        TAXONOMY = BUILTIN
    return TAXONOMY


def classify(code: str, source: str = "") -> dict:
    c = str(code or "").strip()
    for t in current():
        pat = t["code"]
        if pat.endswith("*") and c.upper().startswith(pat[:-1].upper()):
            return t
        if c == pat or c.upper() == pat.upper():
            return t
    if source == "gateway" and c[:1] == "5":
        return next(t for t in TAXONOMY if t["code"] == "5xx")
    if source == "gateway" and c[:1] == "4":
        return next(t for t in TAXONOMY if t["code"] == "400")
    return {"code": c, "source": source, "cls": "unknown", "meaning": "", "fix": ""}


def taxonomy() -> list[dict]:
    return [dict(t) for t in current()]
