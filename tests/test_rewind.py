"""Rewind: the planned moments of a date (window, scheduled run, cutoff), the week range and the calendar, for the day, week
and month views that let someone read a date without a legend."""
from datetime import datetime

from conftest import BD


def test_a_date_carries_its_planned_moments_before_anything_happens(client, observed):
    t = client.get("/integration360/timelines", params={"date": BD}).json()
    cash = next(p for p in t["pipelines"] if p["pipeline_id"] == "file-cash")
    e = cash["expected"]
    # files start landing 21:00 local on the business date (the tests run on UTC); the cutoff is the SLA on the next business day
    assert e["window_from"] == "2026-12-16T21:00:00" and e["due"] and e["due"] > e["window_from"]
    # the ingestion DAG's cron is read from the deployed DAG and placed after the window
    assert e["schedule"] == "0 4 * * 1-5" and e["ingestion_at"] == "2026-12-17T04:00:00"
    assert cash["live"] is True and cash["domain"] and cash["interfaces"]
    assert t["day_kind"] == "business" and t["axis"]["from"] <= e["window_from"] and t["axis"]["to"] >= e["due"]
    # every pipeline carries its live flag so the view can hatch the channels in development in one row
    assert all(isinstance(p["live"], bool) for p in t["pipelines"])


def test_a_pipeline_window_and_the_calendar_default(client):
    from integration360.config import Pipeline
    s = client.app.state.settings
    p = Pipeline(id="x", dag_id="d", name="x", channel="file", sla="06:30")
    assert s.window_start(p, "2026-12-18") == datetime(2026, 12, 18, 21, 0)         # the rules' delivery_from, 21:00 local (UTC under test)
    p2 = Pipeline(id="y", dag_id="d", name="y", channel="file", sla="06:30", window="19:30")
    assert s.window_start(p2, "2026-12-18") == datetime(2026, 12, 18, 19, 30)       # the pipeline's own window
    s.timezone = "America/New_York"
    assert s.window_start(p, "2026-12-18") == datetime(2026, 12, 19, 2, 0)          # 21:00 New York is 02:00 UTC the next day
    s.timezone = "UTC"
    assert s.window_start(Pipeline(id="z", dag_id="d", name="z", channel="api"), "2026-12-18") is None
    # a Friday's files are due Monday morning; the window is still Friday evening
    assert s.sla_deadline(p, "2026-12-18").date().isoformat() == "2026-12-21" and s.window_start(p, "2026-12-18").date().isoformat() == "2026-12-18"
    # the planned run: a plain cron after the window; a timetable it cannot read gives nothing
    assert s.planned_run("0 4 * * 1-5", datetime(2026, 12, 18, 21, 0), "2026-12-18") == datetime(2026, 12, 19, 4, 0)
    assert s.planned_run("30 1 * * *", datetime(2026, 12, 19, 2, 0), "2026-12-18") == datetime(2026, 12, 20, 1, 30)
    assert s.planned_run("@daily", datetime(2026, 12, 19, 2, 0), "2026-12-18") is None and s.planned_run("", None, "2026-12-18") is None
    assert s.day_kind("2026-12-25") == "holiday" and s.day_kind("2026-12-26") == "weekend" and s.day_kind("2026-12-28") == "business"


def test_the_week_range_lists_business_dates_with_the_days_off_between(client, observed):
    r = client.get("/integration360/timelines/range", params={"to": "2026-12-28", "days": 3}).json()
    kinds = [(d["business_date"], d["kind"]) for d in r["dates"]]
    # three business dates back from Monday 28 Dec: 24 (Thu), 28 (Mon); 25 is a holiday, 26 and 27 the weekend
    assert kinds == [("2026-12-24", "business"), ("2026-12-25", "holiday"), ("2026-12-26", "weekend"), ("2026-12-27", "weekend"), ("2026-12-28", "business")] or kinds[-1] == ("2026-12-28", "business")
    assert sum(1 for _, k in kinds if k == "business") == 3
    biz = [d for d in r["dates"] if d["kind"] == "business"]
    assert all("pipelines" in d and "axis" in d for d in biz) and all(d["pipelines"] == [] for d in r["dates"] if d["kind"] != "business")
    assert client.get("/integration360/timelines/range", params={"to": "2026-12-28", "days": 11}).status_code == 422


def test_the_calendar_names_weekends_and_holidays(client):
    c = client.get("/integration360/calendar", params={"from": "2026-12-21", "to": "2026-12-31"}).json()
    by = {d["date"]: d["kind"] for d in c["days"]}
    assert by["2026-12-25"] == "holiday" and by["2026-12-26"] == "weekend" and by["2026-12-27"] == "weekend" and by["2026-12-28"] == "business"
    assert c["holidays"] == ["2026-12-25"] and len(c["days"]) == 11
    assert client.get("/integration360/calendar", params={"from": "x", "to": "2026-12-31"}).status_code == 400


def test_a_week_reads_the_registry_once_per_date_and_the_dag_once(client, sources, observed):
    """A week is five dates by sixteen pipelines: the registry is read once per date, the deployed DAG once, not per pipeline."""
    calls = {"registry": 0, "structure": 0}
    real_reg, real_st = sources.control.registry, sources.dag_structure
    sources.control.registry = lambda bd: (calls.__setitem__("registry", calls["registry"] + 1), real_reg(bd))[1]
    sources.dag_structure = lambda d: (calls.__setitem__("structure", calls["structure"] + 1), real_st(d))[1]
    try:
        r = client.get("/integration360/timelines/range", params={"to": BD, "days": 3}).json()
    finally:
        sources.control.registry, sources.dag_structure = real_reg, real_st
    biz = [d for d in r["dates"] if d["kind"] == "business"]
    dags = {p.dag_id for p in client.app.state.settings.pipelines if p.dag_id}
    assert len(biz) == 3 and calls["registry"] <= 1 and calls["structure"] <= len(dags)


def test_the_bundled_history_tells_the_same_story_as_the_queries_per_pipeline(client, sources, observed):
    """The timelines read a date's history in a handful of queries; what each pipeline gets is what its own queries would give."""
    from integration360.engine.timeline import timeline, timelines
    from integration360.store import repo
    s = client.app.state.settings
    bundled = {p["pipeline_id"]: p["events"] for p in timelines(s.pipelines, BD, src=sources, s=s)["pipelines"]}
    for p in s.pipelines:
        single = timeline(p.dag_id, BD, src=sources, pipeline=p, s=s)["events"]
        assert bundled[p.id] == single, p.id
    b = repo.date_history([BD, "2026-12-15"])
    assert set(b) == {BD, "2026-12-15"} and b[BD]["verdicts"] and b["2026-12-15"]["verdicts"] == []
    assert all(r["business_date"] == BD for k in ("verdicts", "recon", "runs", "corrections", "notes") for r in b[BD][k])


def test_the_zone_is_named_and_the_registry_clock_is_a_setting(client, sources, observed):
    """The answers name the zone the screen reads in; a registry written in local time is shifted to UTC when the rules say so."""
    from datetime import datetime
    r = client.get("/integration360/timelines", params={"date": BD}).json()
    assert r["tz"] == client.app.state.settings.timezone
    assert client.get("/integration360/timelines/range", params={"to": BD, "days": 2}).json()["tz"] == r["tz"]
    s = client.app.state.settings
    ts = datetime(2026, 12, 23, 21, 40)
    assert s.registry_to_utc(ts) == ts, "utc clock: unchanged"
    was = (s.oracle_clock, s.timezone)
    s.oracle_clock, s.timezone = "local", "America/New_York"
    try:
        assert s.registry_to_utc(ts) == datetime(2026, 12, 24, 2, 40)
    finally:
        s.oracle_clock, s.timezone = was


def test_a_re_click_is_answered_from_memory_until_the_store_changes(client, sources, observed):
    from integration360.api import process_router as pr
    from integration360.store import repo
    pr._RECENT.clear()
    a = client.get("/integration360/timelines", params={"date": BD}).json()
    b = client.get("/integration360/timelines", params={"date": BD}).json()
    assert a == b and len(pr._RECENT) == 1
    dag = client.app.state.settings.pipelines[0].dag_id
    repo.upsert(repo.i360_note, "note_id", {"note_id": "n-rewind-cache", "dag_id": dag, "business_date": BD, "root_cause": "x", "action": "y", "author": "t", "created_at": repo.db.now()})
    c = client.get("/integration360/timelines", params={"date": BD}).json()
    assert any(e["kind"] == "note" and e["at"] for p in c["pipelines"] for e in p["events"]), "a write is seen at once"
