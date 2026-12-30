"""ADP-2b airflow_db_reader: the Airflow metadata database, read-only, ideally a
replica. Reads dag_run and task_instance and yields the same callback-shaped
events the REST reader does, so the ingest path is one. Cheaper than the API
(no pagination, no per-run calls) and needs no Airflow user, only a database
user with SELECT on two tables. What it cannot give: log text, so a failed
task's one error line comes from the REST reader when one is configured, or
from the listener's events. Works with Airflow 2.x (execution_date) and 3.x
(logical_date); nothing in `conf` is unpickled, the business date comes from
the run's conf only when it is plain JSON."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from ..services.redactor import redact


class AirflowDbReader:
    def __init__(self, url: str, dags: list[str] | None = None, rest=None, business_date_key: str = "business_date"):
        self.url, self.dags, self.rest, self.bd_key = (url or "").strip(), dags or [], rest, business_date_key
        self.reason = ""
        self.seen: dict = {}       # dag_id -> runs in the last pull's window, whether configured or not
        self._engine: Engine | None = None
        self._cols: dict[str, set] = {}

    @property
    def available(self) -> bool:
        return bool(self.url)

    CONNECT_TIMEOUT_S = 5       # an unreachable host answers in seconds, not minutes: a screen waits on this

    def engine(self) -> Engine:
        if self._engine is None:
            kw: dict = {"pool_pre_ping": True, "future": True}
            u = self.url.lower()
            if u.startswith(("postgresql", "mysql", "mariadb")):
                kw["connect_args"] = {"connect_timeout": self.CONNECT_TIMEOUT_S}
            self._engine = create_engine(self.url, **kw)
        return self._engine

    def _columns(self, table: str) -> set:
        if table not in self._cols:
            from sqlalchemy import inspect
            try:
                self._cols[table] = {c["name"] for c in inspect(self.engine()).get_columns(table)}
            except Exception as e:  # noqa: BLE001
                self.reason = redact(f"{type(e).__name__}: {e}", 200)
                self._cols[table] = set()
        return self._cols[table]

    def ping(self) -> dict:
        try:
            with self.engine().connect() as c:
                n = c.execute(text("SELECT COUNT(*) FROM dag_run WHERE start_date >= :since"), {"since": datetime.now(timezone.utc) - timedelta(days=1)}).scalar()
            return {"ok": True, "detail": f"connected; {n} DAG run(s) in the last day"}
        except Exception as e:  # noqa: BLE001
            self.reason = redact(f"{type(e).__name__}: {e}", 200)
            return {"ok": False, "detail": self.reason}

    def pull(self, since: datetime, log_tail: int = 4000) -> list[dict]:
        if not self.available:
            return []
        rc, tc = self._columns("dag_run"), self._columns("task_instance")
        if not rc or not tc:
            return []
        date_col = "logical_date" if "logical_date" in rc else "execution_date"
        upd = "updated_at" if "updated_at" in rc else "start_date"
        conf_col = ", conf" if "conf" in rc else ""
        events: list[dict] = []
        since_naive = since.replace(tzinfo=None) if since.tzinfo else since
        try:
            with self.engine().connect() as c:
                runs = c.execute(text(f"SELECT dag_id, run_id, state, start_date, end_date, {date_col} AS logical_date{conf_col} FROM dag_run "
                                      f"WHERE {upd} >= :since" + (" AND dag_id IN :dags" if self.dags else "") + f" ORDER BY {upd}"),
                                 {"since": since_naive, **({"dags": tuple(self.dags)} if self.dags else {})}).mappings().all() if not self.dags else \
                       c.execute(text(f"SELECT dag_id, run_id, state, start_date, end_date, {date_col} AS logical_date{conf_col} FROM dag_run WHERE {upd} >= :since ORDER BY {upd}"),
                                 {"since": since_naive}).mappings().all()
                seen = {}
                for r in runs:
                    seen[r["dag_id"]] = seen.get(r["dag_id"], 0) + 1
                self.seen = seen
                runs = [r for r in runs if not self.dags or r["dag_id"] in self.dags]
                if not runs:
                    # the collect prints this line: the usual cause is pipelines.yml naming DAG ids that are not the deployed ones
                    if seen:
                        names = ", ".join(f"{d} ({n})" for d, n in sorted(seen.items(), key=lambda x: -x[1])[:12])
                        self.reason = (f"no run of a configured DAG since {since_naive:%Y-%m-%d %H:%M}; DAGs with runs in that window: {names}"
                                       + (f"; configured: {', '.join(self.dags)}" if self.dags else ""))
                    else:
                        self.reason = f"no DAG run at all since {since_naive:%Y-%m-%d %H:%M}"
                else:
                    self.reason = ""
                # the task instances of every run in the window in a few queries, not one per run: an ingestion DAG that runs every
                # 15 minutes has a thousand runs a month
                from sqlalchemy import bindparam
                tis_by_run: dict[tuple, list] = {}
                by_dag: dict[str, list] = {}
                for r in runs:
                    by_dag.setdefault(r["dag_id"], []).append(r["run_id"])
                q_ti = text("SELECT run_id, task_id, map_index, state, try_number, start_date, end_date, duration FROM task_instance "
                            "WHERE dag_id = :d AND run_id IN :rs ORDER BY start_date").bindparams(bindparam("rs", expanding=True))
                for d, rids in by_dag.items():
                    for i in range(0, len(rids), 200):
                        for ti in c.execute(q_ti, {"d": d, "rs": rids[i:i + 200]}).mappings().all():
                            tis_by_run.setdefault((d, ti["run_id"]), []).append(ti)
                for r in runs:
                    bd = _bd_from_conf(r.get("conf"), self.bd_key)
                    events.append({"kind": "run", "dag_id": r["dag_id"], "run_id": r["run_id"], "state": r["state"], "start_date": _iso(r["start_date"]),
                                   "end_date": _iso(r["end_date"]), "logical_date": _iso(r["logical_date"]), "business_date": bd})
                    for ti in tis_by_run.get((r["dag_id"], r["run_id"]), []):
                        err = None
                        if ti["state"] in ("failed", "up_for_retry") and self.rest is not None and getattr(self.rest, "available", False):
                            try:
                                with self.rest._client() as rc_:
                                    err = self.rest._log_error(rc_, r["dag_id"], r["run_id"], {"task_id": ti["task_id"], "map_index": ti["map_index"], "try_number": ti["try_number"]}, log_tail)
                            except Exception:  # noqa: BLE001
                                err = None
                        events.append({"kind": "task", "dag_id": r["dag_id"], "run_id": r["run_id"], "task_id": ti["task_id"], "map_index": ti["map_index"] if ti["map_index"] is not None else -1,
                                       "state": ti["state"], "try_number": ti["try_number"], "start_date": _iso(ti["start_date"]), "end_date": _iso(ti["end_date"]),
                                       "duration": ti["duration"], "log_url": None, "logical_date": _iso(r["logical_date"]), "business_date": bd, "run_state": r["state"], "error": err})
        except Exception as e:  # noqa: BLE001
            self.reason = redact(f"{type(e).__name__}: {e}", 200)
        return events


    def structure(self, dag_id: str) -> dict | None:
        """The serialised DAG as the scheduler runs it: tasks, edges, types, selectors. None when the table is not readable."""
        from .dag_structure import parse_serialized_dag
        cols = self._columns("serialized_dag")
        if not cols:
            return None
        data_col = "data" if "data" in cols else ("_data" if "_data" in cols else None)
        comp_col = "data_compressed" if "data_compressed" in cols else ("_data_compressed" if "_data_compressed" in cols else None)
        order = "last_updated" if "last_updated" in cols else ("created_at" if "created_at" in cols else None)
        sel = ", ".join(c for c in (data_col, comp_col) if c)
        if not sel:
            return None
        try:
            with self.engine().connect() as c:
                row = c.execute(text(f"SELECT {sel} FROM serialized_dag WHERE dag_id = :d" + (f" ORDER BY {order} DESC" if order else "")), {"d": dag_id}).mappings().first()
        except Exception as e:  # noqa: BLE001
            self.reason = redact(f"{type(e).__name__}: {e}", 200)
            return None
        if not row:
            return None
        payload = row.get(data_col) if data_col else None
        if payload is None and comp_col:
            payload = row.get(comp_col)
        return parse_serialized_dag(payload, dag_id)


def _iso(v):
    return v.isoformat() if isinstance(v, datetime) else (str(v) if v else None)


def _bd_from_conf(conf, key: str):
    """Only plain JSON conf is read; a pickled conf (Airflow 2.x) is left alone."""
    if conf is None:
        return None
    if isinstance(conf, dict):
        return conf.get(key)
    if isinstance(conf, (bytes, bytearray)):
        try:
            conf = conf.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(conf, str) and conf.strip().startswith("{"):
        try:
            return (json.loads(conf) or {}).get(key)
        except ValueError:
            return None
    return None
