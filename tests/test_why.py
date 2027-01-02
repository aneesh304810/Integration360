"""The reasons behind a red or amber verdict, in sentences, from the stored verdict."""
from datetime import datetime as D
from zoneinfo import ZoneInfo

from conftest import BD
from integration360.engine.why import explain

NY = ZoneInfo("America/New_York")


def _v(**o):
    return {"status": "amber", "channel": "file", "completeness": "complete", "timeliness": "on_time", "correctness": "clean", "failing_checks": 0, "reason": "x", **o}


def test_late_says_when_and_by_how_much_in_business_time():
    got = explain(_v(timeliness="late"), {"deadline": "2026-12-29T11:45:00", "finished_at": "2027-01-01T18:03:10"}, NY)
    assert [x["level"] for x in got] == ["amber"]
    assert got[0]["text"] == "Arrived late: the last file finished loading Jan 1, 1:03 PM, and the cutoff was Dec 29, 6:45 AM (3 days 6 hours late)"


def test_every_cause_is_named_worst_first_and_nothing_secret_leaks():
    d = {"registry": [{"file_name": "ACCOUNTS", "status": "QUARANTINED", "error_code": "HEADER_COLUMN_MISMATCH", "error_detail": "password=hunter2"}, {"file_name": "CLIENTS", "status": "ARCHIVED"}],
         "files": {"absent": ["PORTFOLIOGROUPS"]}, "deadline": "2026-12-29T11:45:00", "failed_tasks": [{"task_id": "build_int", "error_code": "ORA-00942", "error_detail": None}],
         "checks": {"failing": ["not_null_x"], "held": [{"model": "stg_cash", "rows": 2, "reasons": [{"code": "MISSING_ACCOUNT", "count": 2}]}], "warnings": []},
         "downstream": {"issues": [{"text": "5 rows not merged: stg_x passed 38, INT_X has 33"}]}}
    got = explain(_v(status="red", completeness="partial", timeliness="late", correctness="failing", failing_checks=1), d, NY)
    text = [x["text"] for x in got]
    assert [x["level"] for x in got] == ["red"] * 3 + ["amber"] * 3 and all(x["todo"] for x in got) and "hunter2" not in str(got)
    assert text[0].startswith("ACCOUNTS was rejected (quarantined): HEADER_COLUMN_MISMATCH") and text[1] == "Airflow task build_int failed: ORA-00942" and text[2] == "1 data check failed: not_null_x"
    assert text[3] == "1 required file has not arrived: PORTFOLIOGROUPS. The cutoff was Dec 29, 6:45 AM" and text[4] == "2 rows held in stg_cash: MISSING_ACCOUNT (2)" and text[5].startswith("5 rows not merged")


def test_green_has_none_and_an_unknown_cause_keeps_the_verdicts_line():
    assert explain(_v(status="green"), {}) == [] and explain(None, {}) == []
    assert explain(_v(channel="event", reason="2 sequence gaps"), {})[0]["text"] == "2 sequence gaps"


def test_done_is_the_last_try_of_every_instance():
    from integration360.engine.summary import _done
    t = lambda i, st, mi=-1, n=1: {"task_id": i, "state": st, "map_index": mi, "try_number": n}  # noqa: E731
    assert _done([t("a", "failed"), t("a", "success", n=2), t("m", "success", 0), t("m", "failed", 1), t("b", "running"), t("s", "skipped"), t("p", "success", 0), t("p", "skipped", 1)]) == ["a", "p"]


def test_the_history_carries_them(client, env, sources):
    from integration360.engine.observe import observe
    observe(sources, [BD], env, now=D(2026, 12, 17, 15, 0))
    rows = [r for rs in client.get("/integration360/history", params={"days": 400}).json()["dags"].values() for r in rs if r["business_date"] == BD]
    assert rows and all("why" in r for r in rows) and all(bool(r["why"]) == (r["status"] in ("red", "amber")) for r in rows if r.get("completeness"))
    assert "hunter2" not in str([r["why"] for r in rows])
