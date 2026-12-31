"""Rows that passed staging against stage 2 and the target: what turns a verdict amber, and what does not."""
from dataclasses import replace
from datetime import datetime

from conftest import BD


def _p(env, pid="file-pos", **kw):
    return replace(next(p for p in env.pipelines if p.id == pid), **{"staging": ("stg_eod_positions",), "intermediate": ("int_position", "int_position_detail"), "marts": ("POSITION_SUMMARY",), **kw})


def test_merged_is_compared_by_table_not_by_sum(env):
    from integration360.engine.downstream import check
    p, ok = _p(env), {"POSITION_SUMMARY": 5}
    got = check(p, {"stg_eod_positions": 38}, {"INT_POSITION": 33, "INT_POSITION_DETAIL": 30}, ok)     # the sum, 63, would hide it
    assert [i["text"] for i in got["issues"]] == ["5 rows not merged: stg_eod_positions passed 38, INT_POSITION has 33"]
    assert check(p, {"stg_eod_positions": 38}, {"INT_POSITION": 38, "INT_POSITION_DETAIL": 0}, ok) == {"issues": [], "unchecked": []}
    # one table unread: the other being short proves nothing
    got = check(p, {"stg_eod_positions": 38}, {"INT_POSITION": 33, "INT_POSITION_DETAIL": None}, ok)
    assert got == {"issues": [], "unchecked": [{"stage": "merged", "table": "INT_POSITION_DETAIL"}]}
    assert check(p, {"stg_eod_positions": 0}, {"INT_POSITION": 0}, {}) == {"issues": [], "unchecked": []}


def test_several_models_pair_by_name_and_own_date_columns_are_left_out(env):
    from integration360.engine.downstream import check
    p = _p(env, staging=("stg_account", "stg_client", "stg_portfolio"), intermediate=("HUB.int_account", "int_client", "int_star@UPD_DATE"), marts=())
    got = check(p, {"stg_account": 10, "stg_client": 4, "stg_portfolio": 900}, {"HUB.INT_ACCOUNT": 9, "INT_CLIENT": 4, "INT_STAR": 0}, {})
    assert [i["text"] for i in got["issues"]] == ["1 row not merged: stg_account passed 10, HUB.INT_ACCOUNT has 9"] and not got["unchecked"]
    got = check(p, {"stg_portfolio": 900}, {"HUB.INT_ACCOUNT": 0, "INT_CLIENT": 0}, {})
    assert got["issues"][0]["text"].startswith("nothing merged into HUB.INT_ACCOUNT, INT_CLIENT")


def test_landed_only_has_to_be_there(env):
    from integration360.engine.downstream import check
    p, merged = _p(env), {"INT_POSITION": 38, "INT_POSITION_DETAIL": 38}
    assert check(p, {"stg_eod_positions": 38}, merged, {"POSITION_SUMMARY": 1})["issues"] == []
    assert check(p, {"stg_eod_positions": 38}, merged, {"POSITION_SUMMARY": 0})["issues"][0]["text"] == "nothing landed in POSITION_SUMMARY: 38 rows passed staging"
    assert check(p, {"stg_eod_positions": 38}, merged, {}) == {"issues": [], "unchecked": [{"stage": "landed", "table": "POSITION_SUMMARY"}]}


def _verdict(env, now, merged=33, state="success", held=0):
    from integration360.engine.verdicts import compute
    p = _p(env)
    reg = [{"file_name": i, "status": "ARCHIVED", "archive_ts": datetime(2026, 12, 17, 4, 0)} for i in p.interfaces]
    return compute(env, {"pipeline": p, "business_date": BD, "run": {"state": state}, "registry": reg, "held": [], "staging": [{"model": "stg_eod_positions", "total_rows": 38, "held_rows": held}],
                         "intermediate": [{"table": "INT_POSITION", "rows": merged}, {"table": "INT_POSITION_DETAIL", "rows": 0}], "marts": [{"table": "POSITION_SUMMARY", "rows": None}]}, now=now)


def test_the_verdict_turns_amber_when_rows_do_not_arrive_and_waits_for_the_build(env):
    early, late = datetime(2026, 12, 17, 5, 0), datetime(2026, 12, 17, 11, 0)       # the cutoff is 06:30
    v = _verdict(env, early)
    assert v["status"] == "amber" and v["correctness"] == "warning" and v["reason"] == "5 rows not merged: stg_eod_positions passed 38, INT_POSITION has 33"
    assert _verdict(env, early, state="running")["reason"].startswith("complete") and "downstream" not in _verdict(env, early, state="running")["detail"]
    assert _verdict(env, late, state="running")["status"] == "amber"
    good = _verdict(env, early, merged=38)
    assert good["status"] == "green" and good["detail"]["downstream"]["unchecked"] == [{"stage": "landed", "table": "POSITION_SUMMARY"}]
    assert _verdict(env, early, merged=33, held=5)["detail"]["downstream"]["issues"] == []       # held rows were never due in stage 2


def test_the_period_says_the_same(env):
    from integration360.engine.recon_period import summarize_period
    p = _p(env)
    reg = [{"file_registry_id": n, "file_name": i, "business_date": BD, "status": "ARCHIVED", "trailer_row_count": 38, "raw_row_count": 38} for n, i in enumerate(p.interfaces)]
    run = lambda now: summarize_period(env, [BD], reg, [], {"stg_eod_positions": {BD: (38, 0)}}, {"POSITION_SUMMARY": {BD: 0}}, now, [p], {"int_position": {BD: 33}, "int_position_detail": {BD: 0}})[0]
    late = run(datetime(2026, 12, 17, 11, 0))
    assert late["state"] == "short" and late["pipelines"][0]["short"] == ["5 rows not merged: stg_eod_positions passed 38, INT_POSITION has 33", "nothing landed in POSITION_SUMMARY: 38 rows passed staging"]
    assert run(datetime(2026, 12, 17, 5, 0))["state"] == "ok"


def test_recon_carries_the_check(client, observed):
    rows = client.get("/integration360/recon", params={"date": BD, "dag_id": "file-pos"}).json()["rows"]
    assert rows and all(set(r["downstream"]) == {"issues", "unchecked"} for r in rows)
