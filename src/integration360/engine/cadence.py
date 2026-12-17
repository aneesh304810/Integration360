"""ENG-7 cadence_baseline and ENG-8 divergence_detector. The baseline is what a
pipeline usually does: how long it runs, when it closes, how many rows it
carries, from its last twenty good dates. Divergence is today outside that,
measured in median absolute deviations so one bad day does not move the bar."""
from __future__ import annotations

from datetime import datetime
from statistics import median


def _mad(xs: list[float]) -> tuple[float, float]:
    m = median(xs)
    return m, (median([abs(x - m) for x in xs]) or (abs(m) * 0.1) or 1.0)


def baseline(history_rows: list[dict], n: int = 20) -> dict:
    """history_rows: the per-date rows for one dag (newest first), as engine.summary.history gives them."""
    good = [r for r in history_rows if r.get("status") == "green" and r.get("duration_s")][:n]
    durs = [float(r["duration_s"]) for r in good]
    closes = [_minute_of_day(r.get("ended_at")) for r in good if isinstance(r.get("ended_at"), datetime)]
    rows = [float(r["rows"]) for r in good if r.get("rows")]
    out = {"dates": len(good)}
    if durs:
        out["duration_s"], out["duration_mad"] = _mad(durs)
    if closes:
        out["close_minute"], out["close_mad"] = _mad([float(c) for c in closes])
    if rows:
        out["rows"], out["rows_mad"] = _mad(rows)
    return out


def divergence(today: dict, base: dict, k: float = 3.0, min_dates: int = 5) -> list[dict]:
    """What is outside k MADs today: duration, close time, row count."""
    out = []
    if base.get("dates", 0) < min_dates:
        return out
    if today.get("duration_s") and base.get("duration_s") is not None:
        d = float(today["duration_s"])
        if abs(d - base["duration_s"]) > k * base["duration_mad"]:
            out.append({"measure": "duration", "today": round(d), "usual": round(base["duration_s"]), "direction": "slower" if d > base["duration_s"] else "faster"})
    if isinstance(today.get("ended_at"), datetime) and base.get("close_minute") is not None:
        c = float(_minute_of_day(today["ended_at"]))
        if abs(c - base["close_minute"]) > k * base["close_mad"]:
            out.append({"measure": "close_time", "today": _hhmm(c), "usual": _hhmm(base["close_minute"]), "direction": "later" if c > base["close_minute"] else "earlier"})
    if today.get("rows") and base.get("rows") is not None:
        r = float(today["rows"])
        if abs(r - base["rows"]) > k * base["rows_mad"]:
            out.append({"measure": "rows", "today": round(r), "usual": round(base["rows"]), "direction": "more" if r > base["rows"] else "fewer"})
    return out


def _minute_of_day(dt: datetime) -> int:
    return dt.hour * 60 + dt.minute


def _hhmm(m: float) -> str:
    m = int(round(m))
    return f"{m // 60:02d}:{m % 60:02d}"
