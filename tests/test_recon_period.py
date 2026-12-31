"""The reconciliation over a week or a month: one row per business date, a gap only once the cutoff has passed."""
from datetime import datetime

BD = "2026-12-16"


def _reg(i, name, bd, status="ARCHIVED", promised=10, loaded=10, **kw):
    return {"file_registry_id": i, "file_name": name, "business_date": bd, "status": status, "trailer_row_count": promised, "raw_row_count": loaded, "error_code": None, **kw}


def _run(env, dates, registry, now, held=None, landed=None, configs=(), pid="file-pos"):
    from integration360.engine.recon_period import summarize_period
    pipes = [p for p in env.pipelines if p.id == pid]
    return {d["business_date"]: d for d in summarize_period(env, dates, registry, list(configs), held or {}, landed or {}, now, pipes)}


CFG = [{"file_name": "EOD_POSITIONS"}, {"file_name": "EODPOSVALAGGR"}]
NOON = datetime(2026, 12, 18, 12, 0)       # Friday: Wednesday's and Thursday's cutoffs have passed, Friday's has not


def test_states_of_a_date(env):
    reg = [_reg(1, "EOD_POSITIONS", "2026-12-14"), _reg(2, "EODPOSVALAGGR", "2026-12-14"),
           _reg(3, "EOD_POSITIONS", "2026-12-15"), _reg(4, "EODPOSVALAGGR", "2026-12-15", loaded=7),
           _reg(5, "EOD_POSITIONS", "2026-12-16", "QUARANTINED", None, None, error_code="TRAILER_COUNT_MISMATCH"),
           _reg(6, "EOD_POSITIONS", "2026-12-17"), _reg(7, "EODPOSVALAGGR", "2026-12-17"),
           _reg(8, "EOD_POSITIONS", "2026-12-18", "LOADING", 10, None)]
    held = {"stg_eod_positions": {"2026-12-14": (20, 0), "2026-12-17": (20, 3)}}
    d = _run(env, [f"2026-12-{n}" for n in range(12, 19)], reg, NOON, held, {"POSITION": {"2026-12-14": 5, "2026-12-18": 9}}, CFG)
    assert list(d) == ["2026-12-18", "2026-12-17", "2026-12-16", "2026-12-15", "2026-12-14"]          # newest first, no weekend
    assert {k: v["state"] for k, v in d.items()} == {"2026-12-14": "ok", "2026-12-15": "gap", "2026-12-16": "gap", "2026-12-17": "held", "2026-12-18": "waiting"}
    ok = d["2026-12-14"]["pipelines"][0]
    assert (ok["expected"], ok["arrived"], ok["promised"], ok["loaded"], ok["staged"], ok["held"], ok["landed"]) == (2, 2, 20, 20, 20, 0, 5)
    assert d["2026-12-15"]["pipelines"][0]["gaps"] == [{"interface": "EODPOSVALAGGR", "kind": "rows", "rows": 3}]
    assert [(g["interface"], g["kind"]) for g in d["2026-12-16"]["pipelines"][0]["gaps"]] == [("EOD_POSITIONS", "failed"), ("EODPOSVALAGGR", "missing")]
    today = d["2026-12-18"]["pipelines"][0]
    assert today["gaps"] == [] and today["waiting"] == ["EOD_POSITIONS", "EODPOSVALAGGR"] and today["arrived"] == 1


def test_a_date_with_nothing_yet_waits_and_lands_nothing(env):
    d = _run(env, ["2026-12-18"], [], NOON, landed={"POSITION": {"2026-12-18": 9}}, configs=CFG)["2026-12-18"]
    r = d["pipelines"][0]
    assert d["state"] == "waiting" and r["arrived"] == 0 and r["promised"] is None and r["landed"] is None


def test_a_redelivered_file_counts_once_and_a_weekend_file_shows(env):
    reg = [_reg(1, "EOD_POSITIONS", "2026-12-16", "QUARANTINED", None, None), _reg(9, "EOD_POSITIONS", "2026-12-16"), _reg(2, "EODPOSVALAGGR", "2026-12-16"), _reg(3, "EOD_POSITIONS", "2026-12-13")]
    d = _run(env, ["2026-12-13", "2026-12-16"], reg, NOON, configs=CFG)
    assert d["2026-12-16"]["state"] == "ok" and d["2026-12-16"]["pipelines"][0]["arrived"] == 2
    assert d["2026-12-13"]["day"] == "weekend" and d["2026-12-13"]["pipelines"][0]["expected"] == 1


class Src:
    """Answers each query with `rows`; `reason` as the Oracle source leaves it after a failure."""
    available = True

    def __init__(self, rows=(), reason=""):
        self.rows, self.reason, self.calls = list(rows), reason, []

    def query(self, sql, binds=None):
        self.calls.append((sql, binds)); return self.rows


def test_window_readers_group_by_date_and_tell_empty_from_unreadable(env):
    from integration360.adapters import HubReader, TargetReader
    src = Src([{"bd": datetime(2026, 12, 15), "total_rows": 9, "held_rows": 2}])
    assert HubReader(src).held_between("stg_x", "2026-12-14", "2026-12-16") == {"2026-12-15": (9, 2)}
    assert src.calls[0][1] == {"a": "2026-12-14", "b": "2026-12-16"} and "2026-12" not in src.calls[0][0]
    assert HubReader(Src()).held_between("stg_x", "2026-12-14", "2026-12-16") == {}
    assert HubReader(Src(reason="ORA-00942")).held_between("stg_x", "2026-12-14", "2026-12-16") is None
    rows, days = [{"bd": datetime(2026, 12, 14), "cnt": 4}, {"bd": datetime(2026, 12, 17), "cnt": 1}], ["2026-12-14", "2026-12-15"]
    assert TargetReader(Src(rows)).counts_between("T", days) == {"2026-12-14": 4, "2026-12-15": 0}
    assert TargetReader(Src(rows), mode="on_or_after").counts_between("T", days) == {"2026-12-14": 5, "2026-12-15": 1}   # as the day view counts it
    assert TargetReader(Src(reason="ORA-00942")).counts_between("T", days) is None and TargetReader(Src()).counts_between("T; DROP", days) is None


def test_endpoint(client, sources, monkeypatch):
    get = lambda **p: client.get("/integration360/recon/summary", params=p)
    r = get(**{"from": "2026-12-14", "to": BD}).json()
    assert [d["business_date"] for d in r["dates"]] == [BD, "2026-12-15", "2026-12-14"]
    cash = next(p for p in r["dates"][0]["pipelines"] if p["pipeline_id"] == "file-cash")
    assert cash["state"] == "gap" and cash["gaps"][0]["error_code"] == "TRAILER_COUNT_MISMATCH" and "hunter2" not in str(r)
    one = get(**{"to": BD, "dag_id": "file-pos"}).json()
    assert [p["pipeline_id"] for p in one["dates"][0]["pipelines"]] == ["file-pos"] and one["dates"][0]["pipelines"][0]["expected"] == 2
    # the day view expects the same interfaces: the ones switched on in FILE_SCHEMA_CONFIG
    assert len(client.get("/integration360/recon", params={"date": BD, "dag_id": "file-pos"}).json()["rows"]) == 2
    assert get(**{"from": BD, "to": "2026-12-14"}).status_code == 400 and get(**{"from": "2026-01-01", "to": BD}).status_code == 400 and get(to="2026-13-45").status_code == 400
    monkeypatch.setattr(sources.control, "registry_between", lambda a, b: [])
    monkeypatch.setattr(type(sources.source), "reason", property(lambda self: "DatabaseError ORA-00942"))
    bad = get(to=BD)
    assert bad.status_code == 503 and "ORA-00942" in bad.json()["detail"]
