"""ADP-1 oracle_control_reader: the loader's control tables. FILE_SCHEMA_CONFIG says
what is expected; FILE_REGISTRY says what arrived, how far it got and why it
stopped; BBH_BUSINESS_DATE_CONTROL, when present, says whether the date closed. Reads
identifiers, states, counts, timestamps and the error code and detail; never a
row of the data itself."""
from __future__ import annotations

from datetime import datetime, timedelta

from ..services.redactor import redact
from .oracle import Source, qualified

STALE_STATES = ("RECEIVED", "VALIDATED", "LOADING")


class OracleControlReader:
    def __init__(self, source: Source):
        self.src = source

    @property
    def available(self) -> bool:
        return self.src.available

    def configs(self) -> list[dict]:
        try:
            t = qualified("file_schema_config")
        except ValueError:
            return []
        rows = self.src.query(f"SELECT FILE_NAME, FILE_NAME_PATTERN, TARGET_RAW_TABLE, DELIVERY_FREQUENCY, HAS_HEADER, HAS_TRAILER, ALLOW_ZERO_ROWS, IS_ACTIVE FROM {t} WHERE IS_ACTIVE = 1 ORDER BY FILE_NAME")
        return [{"file_name": str(r.get("file_name") or "").upper(), "file_name_pattern": str(r.get("file_name_pattern") or ""), "target_raw_table": str(r.get("target_raw_table") or "").upper(),
                 "delivery_frequency": str(r.get("delivery_frequency") or ""), "has_trailer": int(r.get("has_trailer") or 0) == 1,
                 "allow_zero_rows": int(r.get("allow_zero_rows") or 0) == 1} for r in rows]

    def registry(self, business_date: str) -> list[dict]:
        try:
            t = qualified("file_registry")
        except ValueError:
            return []
        rows = self.src.query(
            f"SELECT FILE_REGISTRY_ID, FILE_NAME, SRC_FILE_NAME, BUSINESS_DATE, STATUS, FILE_ROW_COUNT, TRAILER_ROW_COUNT, RAW_ROW_COUNT, RETRY_COUNT, "
            f"ERROR_CODE, ERROR_DETAIL, RECEIVED_TS, VALIDATED_TS, LOAD_START_TS, LOAD_END_TS, ARCHIVE_TS FROM {t} "
            f"WHERE BUSINESS_DATE = TO_DATE(:bd, 'YYYY-MM-DD') ORDER BY FILE_NAME", {"bd": business_date})
        return [self._row(r) for r in rows]

    def registry_between(self, from_bd: str, to_bd: str) -> list[dict]:
        """Every registry row whose business date falls in [from_bd, to_bd]: the file analytics read this once per window."""
        try:
            t = qualified("file_registry")
        except ValueError:
            return []
        rows = self.src.query(
            f"SELECT FILE_REGISTRY_ID, FILE_NAME, SRC_FILE_NAME, BUSINESS_DATE, STATUS, FILE_ROW_COUNT, TRAILER_ROW_COUNT, RAW_ROW_COUNT, RETRY_COUNT, "
            f"ERROR_CODE, ERROR_DETAIL, RECEIVED_TS, VALIDATED_TS, LOAD_START_TS, LOAD_END_TS, ARCHIVE_TS FROM {t} "
            f"WHERE BUSINESS_DATE BETWEEN TO_DATE(:a, 'YYYY-MM-DD') AND TO_DATE(:b, 'YYYY-MM-DD') ORDER BY BUSINESS_DATE, FILE_NAME", {"a": from_bd, "b": to_bd})
        out = [self._row(r) for r in rows]
        return [r for r in out if from_bd <= r["business_date"] <= to_bd]

    def touched_dates(self, since: datetime) -> list[str]:
        """Business dates with a registry row that moved since `since`: a corrected file re-dropped into landing, a retry, an
        archive-only recovery. The collection re-observes those dates, however old, so a correction changes the verdict."""
        try:
            t = qualified("file_registry")
        except ValueError:
            return []
        rows = self.src.query(
            f"SELECT DISTINCT BUSINESS_DATE FROM {t} WHERE RECEIVED_TS >= :s OR VALIDATED_TS >= :s OR LOAD_START_TS >= :s OR LOAD_END_TS >= :s OR ARCHIVE_TS >= :s",
            {"s": since.replace(tzinfo=None)})
        cut = since.replace(tzinfo=None)
        out = set()
        for r in rows:
            bd = r.get("business_date")
            bd = bd.date().isoformat() if isinstance(bd, datetime) else str(bd or "")[:10]
            # the fake answers with whole rows; a real query answers dates only. Either way keep what moved after the cut.
            stamps = [r.get(k) for k in ("received_ts", "validated_ts", "load_start_ts", "load_end_ts", "archive_ts")]
            if any(isinstance(x, datetime) for x in stamps) and not any(isinstance(x, datetime) and x >= cut for x in stamps):
                continue
            if bd:
                out.add(bd)
        return sorted(out)

    def stale(self, minutes: int, now: datetime | None = None) -> list[dict]:
        """Rows left in an in-progress state longer than `minutes`: the gap the loader cannot see itself."""
        try:
            t = qualified("file_registry")
        except ValueError:
            return []
        rows = self.src.query(
            f"SELECT FILE_REGISTRY_ID, FILE_NAME, SRC_FILE_NAME, BUSINESS_DATE, STATUS, FILE_ROW_COUNT, TRAILER_ROW_COUNT, RAW_ROW_COUNT, RETRY_COUNT, "
            f"ERROR_CODE, ERROR_DETAIL, RECEIVED_TS, VALIDATED_TS, LOAD_START_TS, LOAD_END_TS, ARCHIVE_TS FROM {t} "
            f"WHERE STATUS IN ('RECEIVED','VALIDATED','LOADING') AND RECEIVED_TS < SYSTIMESTAMP - NUMTODSINTERVAL(:m, 'MINUTE')", {"m": int(minutes)})
        cut = (now or datetime.utcnow()) - timedelta(minutes=minutes)
        out = []
        for r in rows:
            row = self._row(r)
            ts = row.get("received_ts")
            if str(row.get("status") or "").upper() in STALE_STATES and (ts is None or ts <= cut):
                out.append(row)
        return out

    def date_control(self, business_date: str) -> dict | None:
        return (self.date_controls(business_date, business_date) or {}).get(business_date)

    def date_controls(self, from_bd: str, to_bd: str) -> dict[str, dict] | None:
        """{business date: its control row} for the window; None when the table could not be read, which is not "no row"."""
        try:
            t = qualified("date_control")
        except ValueError:
            return None
        rows = self.src.query(f"SELECT * FROM {t} WHERE BUSINESS_DATE BETWEEN TO_DATE(:a, 'YYYY-MM-DD') AND TO_DATE(:b, 'YYYY-MM-DD')", {"a": from_bd, "b": to_bd})
        if not rows and self.src.reason:
            return None
        out = (self._date_control(r) for r in rows)
        return {d["business_date"]: d for d in out if from_bd <= d["business_date"] <= to_bd}

    @staticmethod
    def _date_control(r: dict) -> dict:
        """One row of either layout: BBH_BUSINESS_DATE_CONTROL, which the ingestion DAG's bbh_date_control.py writes (times in
        UTC), or the earlier DATE_CONTROL design. A failed transformation stamps COMPLETED_TS too: that is its end, not a completion."""
        pick = lambda *ks: next((r[k] for k in ks if r.get(k) is not None), None)  # noqa: E731
        bd, status = r.get("business_date"), str(r.get("status") or "").upper()
        ended, failed = pick("completed_ts", "complete_ts", "closed_at"), status == "TRANSFORM_FAILED"
        num = lambda v: int(v) if v is not None else None  # noqa: E731
        return {"business_date": bd.date().isoformat() if isinstance(bd, datetime) else str(bd or "")[:10], "status": status,
                "sla_cutoff": r.get("sla_cutoff_ts"), "ready_at": r.get("ready_ts"), "triggered_at": pick("triggered_ts", "trigger_ts"),
                "completed_at": None if failed else ended, "failed_at": ended if failed else None, "closed_at": None if failed else ended,
                "expected_feeds": num(r.get("expected_feeds")), "loaded_feeds": num(r.get("loaded_feeds")),
                "missing_feeds": str(r.get("missing_feeds") or ""), "blocked_feeds": str(r.get("blocked_feeds") or ""), "updated_at": r.get("updated_ts"),
                "ingestion_run_id": r.get("ingestion_dag_run_id"), "transformation_run_id": pick("transform_run_id", "transformation_dag_run_id")}

    def raw_columns(self, table: str) -> list[str]:
        """Business columns of a RAW table, in order, without the loader's stamps."""
        from .oracle import ident
        try:
            t = ident(table)
        except ValueError:
            return []
        rows = self.src.query("SELECT COLUMN_NAME FROM ALL_TAB_COLUMNS WHERE TABLE_NAME = :t AND COLUMN_NAME NOT IN ('BUSINESS_DATE','FILE_REGISTRY_ID','FILE_ROW_NUMBER') ORDER BY COLUMN_ID", {"t": t})
        return [str(r.get("column_name") or "").upper() for r in rows]

    @staticmethod
    def _row(r: dict) -> dict:
        def ts(v):
            return v if isinstance(v, datetime) else None
        bd = r.get("business_date")
        return {"file_registry_id": r.get("file_registry_id"), "file_name": str(r.get("file_name") or "").upper(),
                "src_file_name": str(r.get("src_file_name") or ""), "business_date": bd.date().isoformat() if isinstance(bd, datetime) else str(bd or "")[:10],
                "status": str(r.get("status") or "").upper(), "file_row_count": r.get("file_row_count"), "trailer_row_count": r.get("trailer_row_count"),
                "raw_row_count": r.get("raw_row_count"), "retry_count": r.get("retry_count") or 0, "error_code": str(r.get("error_code") or "") or None,
                "error_detail": redact(r.get("error_detail")) or None, "received_ts": ts(r.get("received_ts")), "validated_ts": ts(r.get("validated_ts")),
                "load_start_ts": ts(r.get("load_start_ts")), "load_end_ts": ts(r.get("load_end_ts")), "archive_ts": ts(r.get("archive_ts"))}
