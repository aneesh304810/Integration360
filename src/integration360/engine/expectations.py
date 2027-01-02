"""ENG-2 expectation_evaluator: what each business date owes. For a file pipeline,
the interfaces it lists that are active in FILE_SCHEMA_CONFIG (all of them when
the config cannot be read), less the optional feeds that did not come; for the others, one run. The deadline comes from
the pipeline's SLA in local time."""
from __future__ import annotations

from datetime import datetime

from ..config import Pipeline, Settings


def expected_interfaces(p: Pipeline, configs: list[dict], arrived=()) -> list[str]:
    """`arrived`: the file names the registry has for the date. An optional feed is expected only when it is one of them."""
    if p.channel != "file":
        return []
    active = {c["file_name"] for c in configs} if configs else None
    waived = set(p.optional) - {str(a or "").upper() for a in arrived}
    return [i.upper() for i in p.interfaces if (active is None or i.upper() in active) and i.upper() not in waived]


def deadline(s: Settings, p: Pipeline, business_date: str) -> datetime | None:
    return s.sla_deadline(p, business_date)


def is_business_day(d, s: Settings | None = None) -> bool:
    if s is None:
        return d.weekday() < 5
    return d.weekday() not in s.weekend and d.isoformat() not in s.holidays


def expected_today(s: Settings, business_date: str) -> list[Pipeline]:
    from datetime import date
    if not is_business_day(date.fromisoformat(business_date), s):
        return []
    return [p for p in s.pipelines]
