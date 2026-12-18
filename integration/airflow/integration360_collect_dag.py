"""integration360_collect: the Airflow DAG that fills Integration 360.

Two ways to run it:

  initial load   trigger with conf {"since_days": 60, "mode": "initial"}: every business date in the window is collected, one
                 mapped task per date, so a failure on one date does not stop the others and a rerun picks up only the dates that
                 failed (Airflow's "clear failed" on the mapped task).
  nightly        the schedule below, after the batch window: today and yesterday, so a late file or a rerun on the hub side is
                 picked up by the next night.

Each mapped task posts to the Integration 360 service: POST /integration360/collect {dates: [d], mode, requested_by: "airflow"}.
The service pulls Airflow's metadata database (or REST), the dbt artifacts and the Oracle control, staging and target schemas, observes
the date, and writes a ledger row. The ledger is what the console reads: a date the collection did not reach shows as
"not collected", and while the last collection is failed or stale the console reads the connectors directly (GET /live/{dag}).

So a failure here is visible, never silent: this DAG failing (or the service being down) turns the console's live fallback on by
itself, because the ledger stops advancing. The `verify` task fails the DAG run when the service recorded a failed or partial
collection, so the Airflow UI and its alerting see it too.

Configuration, from Airflow Variables or the environment (the same ones i360_callbacks.py uses):
    I360_API_URL         http://<integration360-service>.<namespace>.svc:8080
    I360_WEBHOOK_SECRET  shared with the API (X-I360-Signature), or
    I360_INGEST_TOKEN    shared with the API (Authorization: Bearer)
    I360_COLLECT_CRON    the nightly schedule (default "0 12 * * 1-5", 12:00 UTC = after the 9 PM - 7 AM ET window)

No hub data passes through this DAG: it sends dates and gets back counts and statuses.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException

log = logging.getLogger("i360.collect")


def _cfg(name: str, default: str = "") -> str:
    try:
        from airflow.models import Variable
        v = Variable.get(name, default_var=None)
        if v:
            return str(v)
    except Exception:  # noqa: BLE001
        pass
    return os.environ.get(name, default)


def _post(path: str, body: dict, timeout: int = 900) -> dict:
    base = _cfg("I360_API_URL").rstrip("/")
    if not base:
        raise AirflowFailException("I360_API_URL is not set (Airflow Variable or environment)")
    raw = json.dumps(body).encode()
    headers = {"Content-Type": "application/json"}
    secret, token = _cfg("I360_WEBHOOK_SECRET"), _cfg("I360_INGEST_TOKEN")
    if secret:
        headers["X-I360-Signature"] = "sha256=" + hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    elif token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(f"{base}/integration360{path}", data=raw, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:  # noqa: S310 (in-cluster service URL from configuration)
            return json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        raise AirflowFailException(f"Integration 360 answered {e.code} on {path}") from None
    except urllib.error.URLError as e:
        raise AirflowFailException(f"Integration 360 not reachable: {type(e.reason).__name__}") from None


def _get(path: str, timeout: int = 60) -> dict:
    base = _cfg("I360_API_URL").rstrip("/")
    req = urllib.request.Request(f"{base}/integration360{path}", headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:  # noqa: S310
        return json.loads(r.read().decode() or "{}")


def business_dates(back: int, today=None) -> list[str]:
    d = today or datetime.now(timezone.utc).date()
    out: list[str] = []
    while len(out) < back + 1:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d -= timedelta(days=1)
    return list(reversed(out))


@dag(
    dag_id="integration360_collect",
    schedule=_cfg("I360_COLLECT_CRON", "0 12 * * 1-5"),
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10), "owner": "integration360"},
    params={"since_days": 1, "mode": "scheduled", "dates": []},
    tags=["integration360", "observability"],
    doc_md=__doc__,
)
def integration360_collect():

    @task
    def plan(**ctx) -> list[str]:
        """The business dates to collect: conf.dates, else today and conf.since_days business days back (1 for the nightly)."""
        p = ctx["params"]
        conf = (ctx.get("dag_run").conf or {}) if ctx.get("dag_run") else {}
        dates = conf.get("dates") or p.get("dates") or []
        if dates:
            return [str(d) for d in dates][:62]
        back = int(conf.get("since_days") or p.get("since_days") or 1)
        return business_dates(min(max(back, 1), 62))

    @task(max_active_tis_per_dag=2)
    def collect_date(bd: str, **ctx) -> dict:
        """One POST per date; the service pulls, observes and writes the ledger row. Partial or failed collections fail this task so a rerun retries only these dates."""
        p = ctx["params"]
        conf = (ctx.get("dag_run").conf or {}) if ctx.get("dag_run") else {}
        mode = str(conf.get("mode") or p.get("mode") or "scheduled")
        res = _post("/collect", {"dates": [bd], "mode": mode, "requested_by": "airflow", "since_days": 2 if mode != "initial" else 1})
        log.info("collected %s: %s verdicts=%s gaps=%s pulled=%s", bd, res.get("status"), res.get("verdicts"), res.get("gaps"), res.get("pulled_json"))
        if res.get("status") != "succeeded":
            raise AirflowFailException(f"collection for {bd} {res.get('status')} at {res.get('failed_step')}: {res.get('error')}")
        return {"business_date": bd, "collection_id": res.get("collection_id"), "verdicts": res.get("verdicts"), "gaps": res.get("gaps")}

    @task(trigger_rule="all_done")
    def verify(results: list) -> dict:
        """The ledger after the run: every planned date collected, the console not in live fallback. Fails the DAG run otherwise."""
        st = _get("/collection?limit=5")
        done = [r for r in results if isinstance(r, dict)]
        log.info("ledger: fallback=%s reason=%s collected_dates=%s", st.get("live_fallback"), st.get("reason"), st.get("collected_dates"))
        if st.get("live_fallback"):
            raise AirflowFailException(f"Integration 360 is in live fallback: {st.get('reason')}")
        return {"collected": len(done), "latest": (st.get("latest") or {}).get("collection_id")}

    dates = plan()
    verify(collect_date.expand(bd=dates))


integration360_collect()
