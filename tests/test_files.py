"""File ingestion analytics: daily health, expected against received on business days only, error trends, reconciliation,
retries, latency, and where the configuration and the outcomes disagree."""
from datetime import datetime

from conftest import BD


def _row(fn, bd, status, **kw):
    base = {"file_registry_id": 1, "file_name": fn, "src_file_name": f"X_{fn}_{bd.replace('-', '')}.out", "business_date": bd, "status": status, "file_row_count": 10, "trailer_row_count": 10,
            "raw_row_count": 10 if status == "ARCHIVED" else None, "retry_count": 0, "error_code": None, "error_detail": None,
            "received_ts": datetime.fromisoformat(bd + "T04:00:00"), "validated_ts": None, "load_start_ts": None, "load_end_ts": None, "archive_ts": datetime.fromisoformat(bd + "T04:12:00") if status == "ARCHIVED" else None}
    base.update(kw)
    return base


def test_summarize_counts_days_errors_retries_latency_and_inconsistencies():
    from integration360.engine.files import summarize
    cfg = [{"file_name": "A", "allow_zero_rows": True, "delivery_frequency": "DAILY", "target_raw_table": "RAW_A"}, {"file_name": "B", "allow_zero_rows": False, "delivery_frequency": "DAILY", "target_raw_table": "RAW_B"},
           {"file_name": "C", "allow_zero_rows": False, "delivery_frequency": "DAILY", "target_raw_table": "RAW_C"}]
    rows = [
        _row("A", "2026-12-14", "ARCHIVED"), _row("B", "2026-12-14", "ARCHIVED", raw_row_count=0, file_row_count=0, trailer_row_count=0),   # Monday: two of three; C missing
        _row("A", "2026-12-15", "QUARANTINED", error_code="ZERO_ROWS_NOT_ALLOWED"),                                                      # rejected empty though A allows zero rows
        _row("B", "2026-12-15", "QUARANTINED", error_code="HEADER_COUNT_MISMATCH"), _row("C", "2026-12-15", "ARCHIVED", retry_count=40),
        _row("B", "2026-12-16", "QUARANTINED", error_code="HEADER_COUNT_MISMATCH"), _row("B", "2026-12-17", "QUARANTINED", error_code="HEADER_COUNT_MISMATCH"),
        _row("A", "2026-12-16", "LOADING"),
        _row("A", "2026-12-11", "ARCHIVED", received_ts=datetime(2026, 12, 15, 9, 0), archive_ts=datetime(2026, 12, 15, 9, 30)),             # processed four days after its business date
        _row("Z", "2026-12-16", "ARCHIVED", file_row_count=10, trailer_row_count=10, raw_row_count=9),                                      # not configured; RAW count differs
    ]
    s = summarize(rows, cfg, from_bd="2026-12-11", to_bd="2026-12-18", retry_threshold=3, lag_days=2, recurring_min=3, now=datetime(2026, 12, 18, 12, 0))
    assert s["totals"] == {"records": 10, "archived": 5, "failed": 4, "in_progress": 1, "success_pct": 55.6, "configured": 3, "observed": 4, "with_retries": 1, "max_retry": 40}
    d = {x["business_date"]: x for x in s["by_date"]}
    assert d["2026-12-14"]["archived"] == 2 and d["2026-12-14"]["zero_rows"] == 1 and d["2026-12-14"]["success_pct"] == 100.0 and d["2026-12-14"]["latency_median_min"] == 12.0
    assert d["2026-12-15"]["failed"] == 2 and d["2026-12-15"]["success_pct"] == 33.3 and d["2026-12-16"]["in_progress"] == 1
    assert s["by_error"][0] == {"code": "HEADER_COUNT_MISMATCH", "count": 3, "pct": 75.0, "files": 1}
    assert s["recurring"] == [{"file_name": "B", "code": "HEADER_COUNT_MISMATCH", "count": 3}]
    assert s["inconsistencies"][0]["kind"] == "zero_rows_rejected_but_allowed" and s["inconsistencies"][0]["file_name"] == "A"
    assert s["retries"] == [{"business_date": "2026-12-15", "file_name": "C", "retry_count": 40, "status": "ARCHIVED", "error_code": None}]
    assert s["lagged"][0]["file_name"] == "A" and s["lagged"][0]["days_late"] == 4
    assert s["recon_mismatch"] == [{"business_date": "2026-12-16", "file_name": "Z", "file_rows": 10, "trailer_rows": 10, "raw_rows": 9}]
    # expected against received: business days only (12 and 13 December are a weekend), nothing demanded after today
    m = {x["business_date"]: x for x in s["missing"]}
    assert "2026-12-12" not in m and "2026-12-13" not in m
    assert m["2026-12-14"]["files"] == ["C"] and m["2026-12-11"]["files"] == ["B", "C"] and m["2026-12-18"]["note"] == "no file at all for the date"
    assert s["window"]["business_days"] == 6
    assert s["coverage"] == {"configured_not_seen": [], "seen_not_configured": ["Z"]}
    top = s["by_file"][0]
    assert top["file_name"] == "B" and top["failed"] == 3 and top["top_error"] == "HEADER_COUNT_MISMATCH" and top["target_raw_table"] == "RAW_B" and top["allow_zero_rows"] is False


def test_files_summary_endpoint_reads_the_window_from_the_control_schema(client, sources):
    r = client.get("/integration360/files/summary", params={"days": 5, "to": BD}).json()
    assert r["window"]["from"] == "2026-12-12" and r["window"]["to"] == BD and r["totals"]["records"] > 0
    assert any(x["code"] == "TRAILER_COUNT_MISMATCH" for x in r["by_error"]) and any(x["code"] == "ZERO_ROWS_NOT_ALLOWED" for x in r["by_error"])
    assert r["rules"] == {"retry_threshold": 3, "lag_days": 2, "recurring_min": 3}
    # the reader asked for the window with binds, never with the dates in the SQL text
    sql, binds = next((q, b) for q, b in sources.source.calls if "BETWEEN TO_DATE(:a" in q)
    assert binds == {"a": "2026-12-12", "b": BD} and "2026-12" not in sql
    # the control schema off: 503 with the reason
    assert client.get("/integration360/files/summary", params={"days": 5, "to": "16-12-2026"}).status_code == 400
