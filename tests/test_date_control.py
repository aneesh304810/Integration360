"""BBH_BUSINESS_DATE_CONTROL as the ingestion DAG writes it, on each date of the reconciliation."""
from datetime import datetime as D

from conftest import BD


class Src:
    available = True

    def __init__(self, rows=(), reason=""):
        self.rows, self.reason, self.calls = list(rows), reason, []

    def query(self, sql, binds=None):
        self.calls.append((sql, binds)); return self.rows


def _row(status, **kw):
    return {"business_date": D(2026, 12, 16), "status": status, "expected_feeds": 40, "loaded_feeds": 40, "missing_feeds": None, "blocked_feeds": None, "ready_ts": D(2026, 12, 17, 4),
            "triggered_ts": D(2026, 12, 17, 4, 1), "completed_ts": D(2026, 12, 17, 5), "transform_run_id": "bd__20261216", "updated_by_run": "x", "updated_ts": D(2026, 12, 17, 5), **kw}


def _read(*rows, reason=""):
    from integration360.adapters import OracleControlReader
    src = Src(rows, reason)
    return OracleControlReader(src), src


def test_the_deployed_table_is_the_default_and_every_column_is_read(env):
    rdr, src = _read(_row("TRANSFORMED"))
    dc = rdr.date_control(BD)
    assert "BBH_BUSINESS_DATE_CONTROL" in src.calls[0][0] and src.calls[0][1] == {"a": BD, "b": BD}
    assert (dc["status"], dc["expected_feeds"], dc["loaded_feeds"], dc["transformation_run_id"]) == ("TRANSFORMED", 40, 40, "bd__20261216")
    assert dc["completed_at"] == D(2026, 12, 17, 5) and dc["failed_at"] is None


def test_a_failed_transformation_ended_but_did_not_complete(env):
    from integration360.engine.gate import evaluate
    dc = _read(_row("TRANSFORM_FAILED"))[0].date_control(BD)
    assert dc["completed_at"] is None and dc["failed_at"] == D(2026, 12, 17, 5)
    triggered = lambda st: evaluate(env, BD, [], [], [], [], {"status": st})["triggered"]  # noqa: E731
    assert triggered("TRANSFORMED") and triggered("TRANSFORM_FAILED") and triggered("TRIGGERED") and not triggered("READY") and not triggered("BLOCKED")


def test_no_row_is_not_an_unreadable_table(env):
    assert _read()[0].date_controls(BD, BD) == {} and _read(reason="DatabaseError ORA-00942")[0].date_controls(BD, BD) is None


def test_its_run_id_pins_the_transformation_run(env):
    from dataclasses import replace
    from integration360.engine.gate import evaluate
    from integration360.services.correlation import correlate
    p = replace(next(x for x in env.pipelines if x.id == "file-cash"), transformation_dag_id="tr")
    runs = [{"dag_id": "tr", "run_key": f"tr:{i}", "run_id": i, "state": "success", "business_date": BD, "started_at": D(2026, 12, 17, h)} for i, h in (("bd__20261216", 4), ("manual__x", 9))]
    gate = evaluate(env, BD, [], [], [], [], _read(_row("TRANSFORMED"))[0].date_control(BD))
    assert correlate(p, BD, runs=runs, tasks=[], tests=[], registry=[], gate=gate)["transformation_run"]["run_id"] == "bd__20261216"


def test_the_day_and_the_period_carry_it(client, sources, monkeypatch):
    day = client.get("/integration360/recon", params={"date": BD}).json()
    assert day["date_control_read"] and day["date_control"]["status"] == "WAITING" and day["date_control"]["missing_feeds"] == "CASH"
    period = lambda: client.get("/integration360/recon/summary", params={"from": "2026-12-14", "to": BD}).json()  # noqa: E731
    got = period()
    assert got["date_control_read"] and {d["business_date"]: (d["date_control"] or {}).get("status") for d in got["dates"]} == {BD: "WAITING", "2026-12-15": None, "2026-12-14": None}
    assert "Status WAITING; feeds loaded 2 of 3; missing CASH;" in client.get("/integration360/evidence", params={"date": BD, "format": "md"}).text
    monkeypatch.setattr(sources.control, "date_controls", lambda a, b: None)
    got = period()
    assert not got["date_control_read"] and got["dates"] and all(d["date_control"] is None for d in got["dates"])
