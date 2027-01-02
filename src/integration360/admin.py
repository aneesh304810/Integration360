"""The connector admin: one place to enter each connector's address, user and
password, test it, and keep it. Values live only in the environment and in the
secrets file (.env by default, mode 0600, ignored by git); the service never
logs or returns a secret, only whether one is set.

Used by `integration360 admin` (an interactive prompt, secrets never echoed)
and by the /integration360/admin page (behind I360_ADMIN_TOKEN)."""
from __future__ import annotations

import glob
import os
import time
import re
import stat
from datetime import date, datetime
from pathlib import Path

import httpx

from .config import ROOT, reset_settings, settings

# ---- what each connector needs. `secret` fields are prompted without echo, stored, and shown only as "set".
CONNECTORS = [
    {"key": "store", "title": "The service's own store", "why": "where verdicts, runs and events are kept; SQLite on a path, or Oracle",
     "fields": [{"env": "I360_STORE_URL", "label": "Store URL", "secret": True, "placeholder": "sqlite:///./integration360.db  or  oracle+oracledb://<user>:<password>@<host>:<port>/?service_name=<service>"}]},
    {"key": "oracle", "title": "Control connection (Oracle, read-only)", "why": "FILE_SCHEMA_CONFIG, FILE_REGISTRY, BBH_BUSINESS_DATE_CONTROL, the RAW_* tables, the event and outbound registries",
     "fields": [{"env": "I360_ORACLE_DSN", "label": "DSN", "secret": False, "placeholder": "<host>:<port>/<service>, or oracle+oracledb://<user>:<password>@<host>:<port>/<service>"},
                {"env": "I360_ORACLE_USER", "label": "User id", "secret": False, "placeholder": "a read-only user"},
                {"env": "I360_ORACLE_PASSWORD", "label": "Password", "secret": True, "placeholder": ""},
                {"env": "I360_ORACLE_SCHEMA", "label": "Control schema owner (optional)", "secret": False, "placeholder": "owner of FILE_SCHEMA_CONFIG, FILE_REGISTRY and the channel tables; empty = the user's own"},
                {"env": "I360_RAW_SCHEMA", "label": "RAW schema owner (optional)", "secret": False, "placeholder": "owner of the RAW_* tables; empty = the control schema"}]},
    {"key": "staging", "title": "Stage 2 connection (Oracle, read-only): the STG_* views and INT_* tables", "why": "held rows and why from the STG_* views (DQ_STATUS_CD, DQ_FAIL_REASON_CDS); rows merged per business date from the INT_* tables; its own database when stage 2 is not on the control one",
     "fields": [{"env": "I360_STAGING_DSN", "label": "DSN", "secret": False, "placeholder": "<host>:<port>/<service> or the oracle+oracledb:// URL; empty = the control connection"},
                {"env": "I360_STAGING_USER", "label": "User id", "secret": False, "placeholder": "a read-only user; empty = the control user"},
                {"env": "I360_STAGING_PASSWORD", "label": "Password", "secret": True, "placeholder": ""},
                {"env": "I360_STAGING_SCHEMA", "label": "Stage 2 schema owner (optional)", "secret": False, "placeholder": "the dbt target owner of the STG_* views and INT_* tables; empty = the control schema"}]},
    {"key": "target", "title": "Target connection (Oracle, read-only): the marts", "why": "rows landed per mart table and business date (stage 3); empty = mart counts off",
     "fields": [{"env": "I360_TARGET_DSN", "label": "DSN", "secret": False, "placeholder": "<host>:<port>/<service> or the oracle+oracledb:// URL"},
                {"env": "I360_TARGET_USER", "label": "User id", "secret": False, "placeholder": "a read-only user"},
                {"env": "I360_TARGET_PASSWORD", "label": "Password", "secret": True, "placeholder": ""},
                {"env": "I360_TARGET_SCHEMA", "label": "Mart schema owner (optional)", "secret": False, "placeholder": "prefix for marts named without an owner in pipelines.yml"},
                {"env": "I360_TARGET_WRITER", "label": "Loading user id (optional)", "secret": False, "placeholder": "the UPD_USER the loads write as; set it to count only this pipeline's rows"}]},
    {"key": "airflow", "title": "Airflow REST API (pull mode)", "why": "runs, task instances, the one error line from a failed task's log",
     "fields": [{"env": "AIRFLOW_API_URL", "label": "API URL", "secret": False, "placeholder": "http://<airflow-api-service>.<namespace>.svc:8080/api/v1"},
                {"env": "AIRFLOW_API_USER", "label": "User id", "secret": False, "placeholder": ""},
                {"env": "AIRFLOW_API_PASSWORD", "label": "Password", "secret": True, "placeholder": ""},
                {"env": "AIRFLOW_API_TOKEN", "label": "Bearer token (instead of user and password)", "secret": True, "placeholder": ""}]},
    {"key": "airflow_db", "title": "Airflow metadata database (pull mode, read-only replica)", "why": "dag_run and task_instance straight from the database: no API user, no pagination; the REST API is then only used for a failed task's log line",
     "fields": [{"env": "AIRFLOW_DB_URL", "label": "Database URL (user and password inside)", "secret": True, "placeholder": "postgresql+psycopg://<user>:<password>@<replica-host>:5432/airflow"}]},
    {"key": "archive", "title": "Event archive (a folder the collector's file sink writes to)", "why": "the independent archive: ingested on each pull, replayed in full with `integration360 replay --from`",
     "fields": [{"env": "I360_EVENT_ARCHIVE", "label": "Folder", "secret": False, "placeholder": "/mnt/event-archive"}]},
    {"key": "splunk", "title": "Splunk (pull mode for the task pods' log stream)", "why": "the dbt JSON log, the Airflow task runner's lines and the loader's EVENT lines, searched by index since the last pull; the same events the listener takes from the forwarder",
     "fields": [{"env": "SPLUNK_URL", "label": "Management URL", "secret": False, "placeholder": "https://<splunk-search-head>:8089"},
                {"env": "SPLUNK_TOKEN", "label": "Token (search on the index)", "secret": True, "placeholder": ""},
                {"env": "SPLUNK_INDEX", "label": "Index", "secret": False, "placeholder": "the application index the forwarder writes to"},
                {"env": "SPLUNK_SOURCETYPES", "label": "Sourcetypes (optional, comma-separated)", "secret": False, "placeholder": "dbt:json,airflow:task,loader"},
                {"env": "SPLUNK_SEARCH", "label": "Extra search terms (optional)", "secret": False, "placeholder": "namespace=<airflow-worker-namespace>"}]},
    {"key": "dbt", "title": "dbt artifacts (pull mode)", "why": "run_results.json and manifest.json per DAG, read from a mounted volume",
     "fields": [{"env": "I360_DBT_ARTIFACTS", "label": "Artifacts directory", "secret": False, "placeholder": "/mnt/dbt-artifacts  (holds <dag_id>/target/run_results.json)"}]},
    {"key": "gateway", "title": "CP API gateway", "why": "the call log: route, caller, decision, HTTP status, latency",
     "fields": [{"env": "I360_GATEWAY_URL", "label": "Admin endpoint (optional; empty = read the GATEWAY_LOG table)", "secret": False, "placeholder": "http://<gateway-admin-service>.<namespace>.svc/calls"},
                {"env": "I360_GATEWAY_TOKEN", "label": "Bearer token", "secret": True, "placeholder": ""}]},
    {"key": "landing", "title": "Landing folder (read-only mount)", "why": "file names and trailer counts before the loader claims them; unclaimed files",
     "fields": [{"env": "I360_LANDING_FOLDER", "label": "Folder", "secret": False, "placeholder": "/mnt/landing"}]},
    {"key": "registry", "title": "Schema registry", "why": "one contract per interface; a file, or the SCHEMA_REGISTRY table when empty",
     "fields": [{"env": "I360_SCHEMA_REGISTRY_FILE", "label": "Registry file", "secret": False, "placeholder": "config/schema_registry.yml"}]},
    {"key": "ingest", "title": "Inbound security (push mode and the listener)", "why": "what the Airflow callbacks, the dbt post-run script and the log forwarder must present",
     "fields": [{"env": "I360_WEBHOOK_SECRET", "label": "HMAC secret (X-I360-Signature)", "secret": True, "placeholder": ""},
                {"env": "I360_INGEST_TOKEN", "label": "Bearer / Splunk token", "secret": True, "placeholder": ""}]},
    {"key": "alerts", "title": "Alert destination", "why": "where red verdicts, gaps, divergences and drift are posted; empty = the log only",
     "fields": [{"env": "I360_ALERT_WEBHOOK", "label": "Webhook URL", "secret": True, "placeholder": "https://<chat-or-pager-webhook>"}]},
    {"key": "admin", "title": "This admin page", "why": "the token the /integration360/admin page asks for; empty = the page is read-only",
     "fields": [{"env": "I360_ADMIN_TOKEN", "label": "Admin token", "secret": True, "placeholder": ""}]},
]
ALL_ENV = [f["env"] for c in CONNECTORS for f in c["fields"]]
SECRET_ENV = {f["env"] for c in CONNECTORS for f in c["fields"] if f["secret"]}


def secrets_file() -> Path:
    p = Path(os.environ.get("I360_SECRETS_FILE", "").strip() or ".env")
    return p if p.is_absolute() else ROOT / p


def current(masked: bool = True) -> dict:
    """{env: value}. Secrets come back as '' or 'set' when masked."""
    out = {}
    for e in ALL_ENV:
        v = os.environ.get(e, "")
        out[e] = ("set" if v else "") if (masked and e in SECRET_ENV) else (_mask_url(v) if (masked and "://" in v) else v)
    return out


def write_env_file(values: dict, path: Path | None = None) -> Path:
    """Write or update KEY=value lines, keeping other lines and comments; owner read/write only."""
    path = path or secrets_file()
    lines = path.read_text().splitlines() if path.exists() else []
    seen = set()
    out = []
    for ln in lines:
        m = re.match(r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=", ln)
        k = m.group(1) if m else None
        if k in values:
            out.append(f"{k}={_quote(values[k])}")
            seen.add(k)
        else:
            out.append(ln)
    for k, v in values.items():
        if k not in seen:
            out.append(f"{k}={_quote(v)}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(out) + "\n")
    try:
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
    except OSError:
        pass
    return path


def _quote(v: str) -> str:
    v = "" if v is None else str(v)
    return v if re.fullmatch(r"[A-Za-z0-9_./:@+=,\-]*", v) else '"' + v.replace("\\", "\\\\").replace('"', '\\"') + '"'


def load_env_file(path: Path | None = None) -> int:
    """Put the file's values into the environment (the file wins). Returns how many were set."""
    path = path or secrets_file()
    if not path.exists():
        return 0
    n = 0
    for ln in path.read_text().splitlines():
        m = re.match(r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$", ln)
        if not m or ln.lstrip().startswith("#"):
            continue
        k, v = m.group(1), m.group(2).strip()
        if v[:1] == '"' and v[-1:] == '"':
            v = v[1:-1].replace('\\"', '"').replace("\\\\", "\\")
        else:
            v = v.split(" #")[0].strip()
        os.environ[k] = v
        n += 1
    return n


def apply(values: dict, persist: bool = True, path: Path | None = None) -> dict:
    """Set the values in this process (empty string clears), persist them, and rebuild settings. Unknown keys are refused."""
    bad = [k for k in values if k not in ALL_ENV]
    if bad:
        raise ValueError("not a connector setting: " + ", ".join(bad))
    clean = {k: ("" if v is None else str(v)) for k, v in values.items()}
    for k, v in clean.items():
        if v == "" and k in SECRET_ENV and values.get(k) is None:
            continue
        os.environ[k] = v
    if persist:
        write_env_file(clean, path)
    reset_settings()
    return {"applied": sorted(clean), "file": str(path or secrets_file()) if persist else None}


# ---------------------------------------------------------------- the checks: read-only, quick, say what they found
def check(key: str, transport: httpx.BaseTransport | None = None) -> dict:
    s = settings()
    e = os.environ.get
    try:
        if key == "store":
            from .store import db
            try:
                db.reset_engine(s.store_url)
            except Exception as ex:  # noqa: BLE001  (a bad URL or a missing driver must not take the admin down)
                why = db.ping_reason() if not isinstance(ex, ModuleNotFoundError) else (
                    "the URL asks for the cx_Oracle driver; write it as oracle+oracledb://... (the service ships python-oracledb)"
                    if "cx_Oracle" in str(ex) else f"driver missing: {ex.name}; pip install 'integration360[oracle]'")
                return _r(False, f"store does not answer: {why}", {"url": _mask_url(s.store_url)})
            ok = db.ping()
            return _r(ok, "store answers" if ok else f"store does not answer: {db.ping_reason()}", {"url": _mask_url(s.store_url)})
        if key == "oracle":
            if not s.oracle_dsn:
                return _r(None, "not configured")
            try:
                import oracledb  # noqa: F401, PLC0415
            except ImportError:
                return _r(False, "the Oracle driver is not installed: pip install 'integration360[oracle]'")
            from .adapters import FakeSource, OracleControlReader, OracleSource  # noqa: F401
            src = OracleSource(s.oracle_dsn, s.oracle_user, s.oracle_password)
            rows = src.query("SELECT 1 AS ok FROM dual")
            if not rows:
                return _r(False, src.reason or "no answer from the database")
            rdr = OracleControlReader(src)
            cfg = rdr.configs()
            reg = rdr.registry(date.today().isoformat())
            return _r(True, f"connected; {len(cfg)} active file configurations, {len(reg)} registry rows today", {"dsn": _mask_host(s.oracle_dsn), "user": s.oracle_user})
        if key in ("staging", "target"):
            dsn, user, pw, name = ((s.staging_dsn, s.staging_user, s.staging_password, "I360_STAGING_DSN") if key == "staging"
                                   else (s.target_dsn, s.target_user, s.target_password, "I360_TARGET_DSN"))
            if not dsn:
                return _r(None, "not configured" + (" (the staging models are read over the control connection)" if key == "staging" else " (mart counts off)"))
            if key == "staging" and (dsn, user) == (s.oracle_dsn, s.oracle_user):
                return _r(True, "same database and user as the control connection; the bad-rows join stays in SQL", {"dsn": _mask_host(dsn), "user": user})
            try:
                import oracledb  # noqa: F401, PLC0415
            except ImportError:
                return _r(False, "the Oracle driver is not installed: pip install 'integration360[oracle]'")
            from .adapters import OracleSource
            src = OracleSource(dsn, user, pw, name=name)
            if not src.query("SELECT 1 AS ok FROM dual"):
                return _r(False, src.reason or "no answer from the database")
            probe = ""
            if key == "staging":
                models = [m for p in s.pipelines for m in p.staging]
                if models:
                    from .adapters.hub_reader import HubReader
                    h = HubReader(src, s.oracle_schema, s.staging_schema, s.raw_schema, staging_source=src).held(models[0], date.today().isoformat())
                    probe = f"; {models[0]} readable" if h and h.get("total_rows") is not None else f"; {models[0]} not readable ({src.reason or 'no rows came back'})"
                ints = [m for p in s.pipelines for m in p.intermediate]
                if ints:
                    from .adapters import TargetReader
                    c = TargetReader(src, s.staging_schema, setting="I360_STAGING_DSN").counts(ints[:1], date.today().isoformat())
                    probe += f"; {ints[0]} readable" if c and c[0].get("rows") is not None else f"; {ints[0]} not readable ({src.reason or 'no rows came back'})"
            else:
                marts = [m for p in s.pipelines for m in p.marts]
                if marts:
                    from .adapters import TargetReader
                    tr = s.rules.get("target") or {}
                    c = TargetReader(src, s.target_schema, str(tr.get("date_column") or "UPD_DATE"), mode=str(tr.get("date_mode") or "on_or_after"),
                                     writer_column=str(tr.get("writer_column") or ""), writer=s.target_writer).counts(marts[:1], date.today().isoformat())
                    probe = f"; {marts[0]} readable" if c and c[0].get("rows") is not None else f"; {marts[0]} not readable ({src.reason or 'no rows came back'})"
            return _r(True, "connected" + probe, {"dsn": _mask_host(dsn), "user": user})
        if key == "airflow":
            if not s.airflow_url:
                return _r(None, "not configured (push mode and the listener still work)")
            from .adapters import AirflowReader
            rdr = AirflowReader(s.airflow_url, s.airflow_user, s.airflow_password, s.airflow_token, transport=transport)
            with rdr._client() as c:
                r = c.get("/dags", params={"limit": 1, "only_active": "true"})
            if r.status_code == 401 or r.status_code == 403:
                return _r(False, f"Airflow refused the credentials (HTTP {r.status_code})")
            if r.status_code != 200:
                return _r(False, f"Airflow answered HTTP {r.status_code}")
            n = (r.json() or {}).get("total_entries")
            return _r(True, f"connected; {n} active DAG(s)", {"url": _mask_host(s.airflow_url)})
        if key == "archive":
            f = e("I360_EVENT_ARCHIVE", "")
            if not f:
                return _r(None, "not configured")
            from .adapters import ArchiveReader
            rdr = ArchiveReader(f)
            if not rdr.available:
                return _r(False, "folder not found or not mounted")
            return _r(True, f"readable; {len(rdr.files())} archive file(s)", {"dir": f})
        if key == "splunk":
            if not (s.splunk_url and s.splunk_index):
                return _r(None, "not configured (the forwarder's second sink feeds the listener directly)")
            from .adapters import SplunkReader
            r = SplunkReader(s.splunk_url, s.splunk_token, s.splunk_index, transport=transport).ping()
            return _r(r["ok"], r["detail"], {"index": s.splunk_index})
        if key == "airflow_db":
            if not s.airflow_db_url:
                return _r(None, "not configured (the REST API, push mode and the listener still work)")
            from .adapters import AirflowDbReader
            r = AirflowDbReader(s.airflow_db_url).ping()
            return _r(r["ok"], r["detail"], {"driver": s.airflow_db_url.split("://")[0]})   # never the host, user or path
        if key == "dbt":
            if not s.dbt_artifacts:
                return _r(None, "not configured (push mode still works)")
            if not os.path.isdir(s.dbt_artifacts):
                return _r(False, "directory not found or not mounted")
            n = len(glob.glob(os.path.join(s.dbt_artifacts, "**", "run_results.json"), recursive=True))
            return _r(True, f"readable; {n} run_results.json found", {"dir": s.dbt_artifacts})
        if key == "gateway":
            if not s.gateway_url:
                return _r(None, "no endpoint: the GATEWAY_LOG table is read through the Oracle connector")
            headers = {"Accept": "application/json"}
            if s.gateway_token:
                headers["Authorization"] = f"Bearer {s.gateway_token}"
            with httpx.Client(timeout=10, transport=transport) as c:
                r = c.get(s.gateway_url, params={"date": date.today().isoformat(), "limit": 1}, headers=headers)
            if r.status_code in (401, 403):
                return _r(False, f"the gateway refused the token (HTTP {r.status_code})")
            return _r(r.status_code == 200, f"HTTP {r.status_code}", {"url": _mask_host(s.gateway_url)})
        if key == "landing":
            f = e("I360_LANDING_FOLDER", "")
            if not f:
                return _r(None, "not configured")
            if not os.path.isdir(f):
                return _r(False, "folder not found or not mounted")
            n = len([x for x in os.listdir(f) if x.lower().endswith(".out")])
            return _r(True, f"readable; {n} .out file(s) in landing", {"dir": f})
        if key == "registry":
            from .adapters import SchemaRegistryReader
            rdr = SchemaRegistryReader(None, s.schema_registry_file or "config/schema_registry.yml")
            cs = rdr.contracts()
            return _r(bool(cs), f"{len(cs)} contract(s)" if cs else (rdr.reason or "no contracts"), {"file": s.schema_registry_file or "config/schema_registry.yml"})
        if key == "ingest":
            if s.webhook_secret and s.ingest_token:
                return _r(True, "HMAC signature and bearer token both accepted")
            if s.webhook_secret or s.ingest_token:
                return _r(True, "HMAC signature accepted" if s.webhook_secret else "bearer / Splunk token accepted")
            return _r(None, "neither set: unsigned postings are accepted (fine on a private network, not beyond it)")
        if key == "alerts":
            w = s.alert_webhook
            if not w:
                return _r(None, "not configured: alerts go to the log")
            return _r(w.startswith("http"), "webhook URL set" if w.startswith("http") else "not a URL", {"url": _mask_host(w)})
        if key == "admin":
            return _r(True if e("I360_ADMIN_TOKEN") else None, "token set: the admin page accepts changes" if e("I360_ADMIN_TOKEN") else "no token: the admin page is read-only")
    except Exception as ex:  # noqa: BLE001
        from .services.redactor import redact
        return _r(False, redact(f"{type(ex).__name__}: {ex}", 300))
    return _r(None, "unknown connector")


def check_all(transport: httpx.BaseTransport | None = None, timeout_s: float = 20.0, parallel: bool = True) -> list[dict]:
    """Every connector's check. In parallel, each under a time limit: an Oracle connect that hangs or a gateway that never
    answers reports "timed out" instead of holding the whole page. The store check runs first and alone, because it resets
    the engine the other checks use."""
    out: dict[str, dict] = {}
    rest = [c for c in CONNECTORS if c["key"] != "store"]
    store = next((c for c in CONNECTORS if c["key"] == "store"), None)
    if store:
        out["store"] = {"key": "store", "title": store["title"], **check("store", transport)}
    if not parallel:
        for c in rest:
            out[c["key"]] = {"key": c["key"], "title": c["title"], **check(c["key"], transport)}
    else:
        from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutTimeout
        pool = ThreadPoolExecutor(max_workers=min(8, len(rest) or 1), thread_name_prefix="i360-check")
        futures = {c["key"]: pool.submit(check, c["key"], transport) for c in rest}
        deadline = time.monotonic() + timeout_s
        for c in rest:
            try:
                r = futures[c["key"]].result(timeout=max(0.0, deadline - time.monotonic()))
            except FutTimeout:
                r = _r(False, f"timed out after {int(timeout_s)}s: the address does not answer or a firewall drops the connection")
            except Exception as ex:  # noqa: BLE001
                r = _r(False, f"check failed: {type(ex).__name__}")
            out[c["key"]] = {"key": c["key"], "title": c["title"], **r}
        pool.shutdown(wait=False)      # a hung check finishes in the background; the page is not held for it
    return [out[c["key"]] for c in CONNECTORS if c["key"] in out]


def _r(ok, detail: str, extra: dict | None = None) -> dict:
    """A check's result. The detail is a driver's or a server's message when a check fails, so it goes through the same
    redactor as every stored free-text field: no hostname, address or credential reaches the page or the terminal."""
    from .services.redactor import redact
    return {"ok": ok, "state": "ok" if ok else ("off" if ok is None else "failed"), "detail": redact(detail, 400), "checked_at": datetime.utcnow().isoformat(timespec="seconds"), **(extra or {})}


def _mask_url(u: str) -> str:
    return re.sub(r"://([^:/@]+):([^@]*)@", r"://\1:***@", u or "")


def _mask_host(u: str) -> str:
    """Show the scheme and the last path piece, never the host."""
    m = re.match(r"^(\w+://)?([^/]+)(/.*)?$", u or "")
    if not m:
        return u or ""
    return f"{m.group(1) or ''}<host>{m.group(3) or ''}"
