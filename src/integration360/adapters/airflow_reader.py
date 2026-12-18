"""ADP-2 airflow_reader: pull mode over Airflow's stable REST API. DAG runs updated
since a watermark, their task instances, and for a failed task the tail of its
log, from which only the one error line is kept, redacted. Each pulled record
is shaped like the push-mode callback event, so both leave identical rows."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import httpx

from ..ingest.parse import error_line


class AirflowReader:
    def __init__(self, url: str, user: str = "", password: str = "", token: str = "", dags: list[str] | None = None,
                 transport: httpx.BaseTransport | None = None, business_date_key: str = "business_date"):
        self.url, self.user, self.password, self.token, self.dags, self.transport, self.bd_key = url.rstrip("/"), user, password, token, dags or [], transport, business_date_key
        self.reason = ""

    @property
    def available(self) -> bool:
        return bool(self.url)

    def _client(self) -> httpx.Client:
        headers = {"Accept": "application/json"}
        auth = None
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        elif self.user:
            auth = (self.user, self.password)
        return httpx.Client(base_url=self.url, headers=headers, auth=auth, timeout=20, transport=self.transport)

    def _get(self, c: httpx.Client, path: str, **params):
        r = c.get(path, params={k: v for k, v in params.items() if v is not None})
        r.raise_for_status()
        return r.json()

    def structure(self, dag_id: str) -> dict | None:
        """The DAG and its tasks from the REST API, in the same shape the database reader gives."""
        from .dag_structure import parse_rest
        if not self.available:
            return None
        try:
            with self._client() as c:
                dag = self._get(c, f"/dags/{dag_id}")
                tasks = self._get(c, f"/dags/{dag_id}/tasks").get("tasks", [])
        except Exception as e:  # noqa: BLE001
            self.reason = str(type(e).__name__)
            return None
        return parse_rest(dag, tasks, dag_id)

    def dag_ids(self, c: httpx.Client) -> list[str]:
        if self.dags:
            return self.dags
        out, offset = [], 0
        while True:
            data = self._get(c, "/dags", limit=100, offset=offset, only_active="true")
            out += [d["dag_id"] for d in data.get("dags", [])]
            offset += 100
            if offset >= int(data.get("total_entries") or 0):
                break
        return out

    def pull(self, since: datetime, log_tail: int = 4000) -> list[dict]:
        """Events in callback shape for every run updated since `since`: one run event and one task event per task instance."""
        if not self.available:
            return []
        since_s = since.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if since.tzinfo else since.strftime("%Y-%m-%dT%H:%M:%SZ")
        events: list[dict] = []
        try:
            with self._client() as c:
                for dag in self.dag_ids(c):
                    runs = self._get(c, f"/dags/{dag}/dagRuns", updated_at_gte=since_s, limit=100, order_by="-updated_at").get("dag_runs", [])
                    for run in runs:
                        rid = run.get("dag_run_id")
                        conf = run.get("conf") or {}
                        bd = conf.get(self.bd_key)
                        events.append({"kind": "run", "dag_id": dag, "run_id": rid, "state": run.get("state"), "start_date": run.get("start_date"),
                                       "end_date": run.get("end_date"), "logical_date": run.get("logical_date") or run.get("execution_date"), "business_date": bd})
                        tis = self._get(c, f"/dags/{dag}/dagRuns/{rid}/taskInstances", limit=200).get("task_instances", [])
                        for ti in tis:
                            err = None
                            if ti.get("state") in ("failed", "up_for_retry") and ti.get("try_number"):
                                err = self._log_error(c, dag, rid, ti, log_tail)
                            events.append({"kind": "task", "dag_id": dag, "run_id": rid, "task_id": ti.get("task_id"), "map_index": ti.get("map_index", -1),
                                           "state": ti.get("state"), "try_number": ti.get("try_number"), "start_date": ti.get("start_date"), "end_date": ti.get("end_date"),
                                           "duration": ti.get("duration"), "log_url": None, "logical_date": run.get("logical_date"), "business_date": bd,
                                           "run_state": run.get("state"), "error": err})
            self.reason = ""
        except Exception as e:  # noqa: BLE001
            self.reason = type(e).__name__
        return events

    def _log_error(self, c: httpx.Client, dag: str, rid: str, ti: dict, tail: int) -> str | None:
        try:
            mi = ti.get("map_index", -1)
            path = f"/dags/{dag}/dagRuns/{rid}/taskInstances/{ti['task_id']}" + (f"/{mi}" if isinstance(mi, int) and mi >= 0 else "") + f"/logs/{ti['try_number']}"
            r = c.get(path, headers={"Accept": "text/plain"}, params={"full_content": "false"})
            if r.status_code != 200:
                return None
            return error_line(r.text[-tail:]) or None
        except Exception:  # noqa: BLE001
            return None


def default_since(minutes: int = 30) -> datetime:
    return datetime.now(timezone.utc) - timedelta(minutes=minutes)
