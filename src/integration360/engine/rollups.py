"""ENG-5 rollup_builder: one row per channel per business date from the verdicts,
for the estate board and the month grid."""
from __future__ import annotations

CHANNELS = ("event", "file", "api", "outbound")


def rollup(verdicts: list[dict], business_date: str) -> list[dict]:
    out = []
    for ch in CHANNELS:
        vs = [v for v in verdicts if v.get("business_date") == business_date and v.get("channel") == ch]
        files = [d for v in vs for d in [(v.get("detail_json") if isinstance(v.get("detail_json"), dict) else v.get("detail") or {}).get("files") or {}]]
        out.append({"business_date": business_date, "channel": ch, "pipelines": len(vs),
                    "green": sum(1 for v in vs if v.get("status") == "green"), "amber": sum(1 for v in vs if v.get("status") == "amber"),
                    "red": sum(1 for v in vs if v.get("status") == "red"), "none": sum(1 for v in vs if v.get("status") == "none"),
                    "expected_files": sum(len(f.get("expected") or []) for f in files), "arrived": sum(len(f.get("archived") or []) + len(f.get("quarantined") or []) + len(f.get("failed") or []) + len(f.get("in_flight") or []) for f in files),
                    "loaded": sum(len(f.get("archived") or []) for f in files), "held_rows": sum(int(v.get("held_rows") or 0) for v in vs),
                    "late": sum(1 for v in vs if v.get("timeliness") == "late"), "open": sum(1 for v in vs if v.get("closed") == "open")})
    return out
