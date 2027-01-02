"""One ingestion DAG for every file pipeline: whose failure is it? And a documentation task is nobody's."""
from dataclasses import replace
from datetime import datetime as D

import pytest
from conftest import BD


@pytest.fixture
def shared(env):
    """Cash and positions on one ingestion DAG, with a separate transformation DAG."""
    import copy
    s = copy.copy(env)
    s.pipelines = tuple(replace(p, dag_id="bbh_file_ingestion", transformation_dag_id="bbh_transformation_dag", staging=(), intermediate=(), marts=()) if p.id in ("file-pos", "file-cash") else p for p in env.pipelines)
    return s


def _judge(s, tasks, run_state="success", trun_state="success", statuses=("ARCHIVED",)):
    from integration360.engine.verdicts import compute
    from integration360.services.correlation import correlate
    p = next(x for x in s.pipelines if x.id == "file-cash")
    at = D(2026, 12, 17, 3, 0)
    reg = [{"file_name": i, "status": statuses[n % len(statuses)], "load_start_ts": at, "load_end_ts": at, "archive_ts": at} for n, i in enumerate(p.interfaces)]
    runs = [{"dag_id": "bbh_file_ingestion", "run_key": "i", "run_id": "i", "state": run_state, "started_at": D(2026, 12, 17, 2, 58), "ended_at": D(2026, 12, 17, 3, 5)},
            {"dag_id": "bbh_transformation_dag", "run_key": "t", "run_id": "t", "state": trun_state, "business_date": BD, "started_at": D(2026, 12, 17, 3, 6), "ended_at": D(2026, 12, 17, 3, 20)}]
    ctx = correlate(p, BD, runs=runs, tasks=tasks, tests=[], registry=reg, settings=s)
    return compute(s, ctx, now=D(2026, 12, 17, 5, 0)), ctx


def _t(run, task, mi=-1):
    return {"run_key": run, "task_key": f"{run}:{task}:1:{mi}", "task_id": task, "map_index": mi, "state": "failed"}


def test_another_pipelines_file_does_not_fail_this_one(shared):
    v, _ = _judge(shared, [_t("i", "process_file", 0)], run_state="failed")
    assert v["status"] == "green" and v["failed_task"] is None and v["detail"]["tasks_aside"][0]["why"] == "other_file"


def test_the_run_wide_file_check_repeats_and_does_not_add(shared):
    both = [_t("i", "process_file", 0), _t("i", "check_file_results")]
    v, _ = _judge(shared, both, run_state="failed")
    assert v["status"] == "green" and [a["why"] for a in v["detail"]["tasks_aside"]] == ["other_file", "summary"]
    assert _judge(shared, both, run_state="failed", statuses=("ARCHIVED", "FAILED"))[0]["failed_task"] == "process_file"
    assert _judge(shared, [_t("i", "intake_from_source"), _t("i", "check_file_results")], run_state="failed")[0]["failed_task"] == "intake_from_source"


def test_its_own_file_or_a_shared_step_still_does(shared):
    assert _judge(shared, [_t("i", "process_file", 0)], statuses=("ARCHIVED", "FAILED"))[0]["status"] == "red"
    assert _judge(shared, [_t("i", "intake_from_source")])[0]["reason"] == "task intake_from_source failed"
    assert _judge(shared, [_t("i", "process_file", 0), _t("t", "build_int")], trun_state="failed")[0]["failed_task"] == "build_int"
    assert _judge(shared, [], run_state="failed")[0]["status"] == "red"            # no task known to explain it: the run's word stands


def test_a_dag_of_its_own_keeps_every_failure(env):
    from integration360.services.correlation import set_aside
    p = next(x for x in env.pipelines if x.id == "file-pos")
    only = type("S", (), {"side_tasks": set(), "summary_tasks": set(), "shares_dag": lambda self, q: False})()
    assert set_aside(p, [_t("i", "process_file", 0)], {"run_key": "i"}, [{"status": "ARCHIVED"}], only) == []


def test_documentation_is_mentioned_and_fails_nothing(shared):
    from integration360.engine.downstream import built
    v, ctx = _judge(shared, [_t("t", "generate_docs")], trun_state="failed")
    assert v["status"] == "green" and v["reason"].endswith("generate_docs did not finish, data not affected")
    assert built({**ctx, "run": None}) and ctx["transformation_run"]["run_state"] == "failed"
    both, ctx = _judge(shared, [_t("t", "generate_docs"), _t("t", "build_imds")], trun_state="failed")
    assert both["status"] == "red" and not built({**ctx, "run": None})


def test_history_does_not_name_a_task_that_was_set_aside(shared):
    from integration360.engine.summary import history
    tasks = [_t("i", "process_file", 0), _t("t", "generate_docs")]
    v, ctx = _judge(shared, tasks, trun_state="failed")
    runs = [{**ctx["run"]}, {**ctx["transformation_run"], "state": "failed"}]
    row = next(r for r in history(runs, tasks, [], verdicts=[v], pipelines=shared.pipelines)["file-cash"] if r["business_date"] == BD)
    assert row["status"] == "green" and row["failed_task"] is None and all(x["failed_task"] is None for x in row["stages"])
