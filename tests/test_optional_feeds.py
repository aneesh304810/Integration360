"""Feeds the vendor does not send every day: absent is fine, one that arrives is judged like any other."""
from datetime import datetime as D

import pytest
from conftest import BD

OPTIONAL = {"ACCOUNTSUPPLEMENTAL", "MODELALLOC", "MODELSINTEXT", "PORTFOLIO"}
AFTER = D(2027, 1, 1)


def _acct(s):
    return next(p for p in s.pipelines if "PORTFOLIO" in p.interfaces)


def _reg(names, **bad):
    at = D(2026, 12, 17, 3, 0)
    return [{"business_date": BD, "file_registry_id": n, "file_name": i, "status": bad.get(i, "ARCHIVED"), "trailer_row_count": 5, "raw_row_count": 5, "load_start_ts": at, "load_end_ts": at, "archive_ts": at}
            for n, i in enumerate(names)]


def _verdict(s, reg, configs=()):
    from integration360.engine.verdicts import compute
    from integration360.services.correlation import correlate
    return compute(s, correlate(_acct(s), BD, runs=[], tasks=[], tests=[], registry=reg, settings=s), configs=list(configs), now=AFTER)


def test_the_list_is_read_from_the_rules(env):
    assert env.optional_feeds == OPTIONAL and set(_acct(env).optional) == {"ACCOUNTSUPPLEMENTAL", "PORTFOLIO"}


def test_absent_is_fine_everywhere(env):
    from integration360.engine.gaps import detect
    from integration360.engine.recon_period import pipeline_date
    from integration360.engine.reconciler import reconcile
    p = _acct(env)
    reg = _reg([i for i in p.interfaces if i not in OPTIONAL])
    v = _verdict(env, reg)
    assert v["completeness"] == "complete" and not v["detail"]["files"]["absent"]
    assert not [g for g in detect(env, BD, [{"pipeline": p, "registry": reg}], [], [], now=AFTER) if g["kind"] == "missing_file"]
    assert all(r["status"] != "NOT ARRIVED" for r in reconcile({"pipeline": p, "registry": reg}))
    row = pipeline_date(env, p, BD, reg, [], {}, {}, AFTER)
    assert row["state"] == "ok" and row["expected"] == row["archived"] == len(reg)


@pytest.mark.parametrize("status,completeness,state", [("ARCHIVED", "complete", "ok"), ("QUARANTINED", "partial", "gap")])
def test_one_that_arrives_is_counted_and_judged(env, status, completeness, state):
    from integration360.engine.recon_period import pipeline_date
    p = _acct(env)
    reg = _reg([i for i in p.interfaces if i != "ACCOUNTSUPPLEMENTAL"], PORTFOLIO=status)
    v = _verdict(env, reg)
    assert v["completeness"] == completeness and "PORTFOLIO" in v["detail"]["files"]["expected"]
    assert (v["status"] == "red") == (status == "QUARANTINED")
    assert pipeline_date(env, p, BD, reg, [], {}, {}, AFTER)["state"] == state


def test_a_required_file_is_still_missed(env):
    from integration360.engine.recon_period import pipeline_date
    p = _acct(env)
    reg = _reg([i for i in p.interfaces if i not in OPTIONAL | {"ACCOUNTS"}])
    assert _verdict(env, reg)["detail"]["files"]["absent"] == ["ACCOUNTS"]
    assert [g["interface"] for g in pipeline_date(env, p, BD, reg, [], {}, {}, AFTER)["gaps"]] == ["ACCOUNTS"]
    assert len(pipeline_date(env, p, BD, [], [], {}, {}, AFTER)["gaps"]) == len(p.interfaces) - 2       # nothing came: the required ones


def test_the_gate_and_the_file_summary_agree(env):
    from integration360.engine.files import summarize
    from integration360.engine.gate import evaluate
    cfg = [{"file_name": n, "delivery_frequency": "DAILY", "is_active": 1} for n in ("ACCOUNTS", "PORTFOLIO")]
    arm = lambda reg: evaluate(env, BD, [], [], cfg, reg, None)["arms"][1]  # noqa: E731
    assert arm(_reg(["ACCOUNTS"]))["met"] and not arm(_reg(["ACCOUNTS", "PORTFOLIO"], PORTFOLIO="FAILED"))["met"] and not arm(_reg(["PORTFOLIO"]))["met"]
    out = summarize(_reg(["ACCOUNTS"]), cfg, from_bd=BD, to_bd=BD, now=AFTER, optional=env.optional_feeds)
    assert out["missing"] == [] and out["by_date"][0]["expected"] == 1
