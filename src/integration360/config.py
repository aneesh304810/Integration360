"""Settings from the environment and the pipelines file. Nothing here holds a value
that should not be in a log: credentials are read where they are used and never
repeated back by the API."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

ROOT = Path(__file__).resolve().parents[2]
PKG = Path(__file__).resolve().parent


def config_path(path: str) -> Path:
    """Where a config file is. An absolute path is taken as given. A relative one such as config/pipelines.yml is looked for
    under the root (the standalone repository), then under config/integration360/ beside the package or under the root (a
    host application's own copy of the file, which wins over the vendored one), then under the package's own config/ (the
    vendored copy). The first that exists; else the root path, so a caller's "not found" names a sensible place."""
    p = Path(path)
    if p.is_absolute():
        return p
    name = p.name
    for cand in (ROOT / p, PKG.parent / "config" / "integration360" / name, ROOT / "config" / "integration360" / name, PKG / "config" / name):
        if cand.exists():
            return cand
    return ROOT / p


def oracle_connection(dsn: str, user: str = "", password: str = "") -> tuple[str, str, str]:
    """Accept the DSN either as easy-connect `host:port/service` or as a URL `oracle+oracledb://user:password@host:port/service`
    (or `/?service_name=service`). Returns (easy-connect dsn, user, password); a user or password given separately wins."""
    d = (dsn or "").strip()
    if "://" not in d:
        return d, user, password
    from urllib.parse import unquote, urlsplit
    u = urlsplit(d)
    svc = ""
    for part in (u.query or "").split("&"):
        k, _, v = part.partition("=")
        if k.lower() in ("service_name", "sid") and v:
            svc = v
    if not svc:
        svc = (u.path or "").strip("/")
    host = u.hostname or ""
    port = f":{u.port}" if u.port else ""
    easy = f"{host}{port}/{svc}" if svc else f"{host}{port}"
    return easy, user or unquote(u.username or ""), password or unquote(u.password or "")


def cp360_store_url() -> str:
    """CP 360's own database setting, CP_CATALOG_DB_DSN as user/password@host:port/service, as the store URL. Integration 360
    is part of CP 360, so with no I360_STORE_URL of its own the service keeps its tables in CP 360's database."""
    dsn = (os.environ.get("CP_CATALOG_DB_DSN") or "").strip()
    if not dsn:
        return ""
    if "://" in dsn:
        return dsn
    from urllib.parse import quote
    cred, _, host = dsn.rpartition("@")
    user, _, pw = cred.partition("/")
    hostport, _, service = host.partition("/")
    url = f"oracle+oracledb://{quote(user, safe='')}:{quote(pw, safe='')}@{hostport}/"
    return url + (f"?service_name={service}" if service else "")


def env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


@dataclass(frozen=True)
class Pipeline:
    id: str
    dag_id: str
    name: str
    channel: str                      # file | event | api | outbound
    domain: str = "Non-accounting"
    interfaces: tuple[str, ...] = ()  # FILE_SCHEMA_CONFIG.FILE_NAME values expected (file channel)
    staging: tuple[str, ...] = ()     # dbt staging models carrying DQ_STATUS_CD (the staging connection)
    intermediate: tuple[str, ...] = ()  # stage 2 INT_* tables (incremental merge, BUSINESS_DATE, no DQ columns) counted per date over the staging connection
    restatements: tuple[str, ...] = ()  # TABLE@UPDATED_COLUMN/BUSINESS_COLUMN[@stage2|@target]: rows this date's load changed that belong to an earlier business date
    transformation_dag_id: str = ""   # the dbt DAG when it is not the ingestion DAG (one ingestion DAG for every file pipeline, one transformation DAG)
    marts: tuple[str, ...] = ()       # target tables counted per business date (the target connection), e.g. OWNER.TABLE
    topic: str = ""                   # event channel
    route: str = ""                   # api channel
    loader: str = ""                  # outbound channel: the loader type in the submission registry
    sla: str = ""                     # "HH:MM" local time the pipeline should have closed by
    window: str = ""                  # "HH:MM" local time the files start landing on the business date (file channel); rules.calendar.delivery_from otherwise
    live: bool = True                 # false while the channel is in development: no verdict is judged, CP 360 shows its demo

    optional: tuple[str, ...] = ()    # the interfaces that may be absent on a date, set from rules.files.optional_feeds when the pipelines are loaded
    accounting: bool = False          # set from rules.accounting_domains when the pipelines are loaded


@dataclass
class DatasetSource:
    """One table a dataset's versions come from: the business date's own delivery, or a change feed carrying later rows."""
    table: str
    feed: str = ""
    kind: str = "delivery"   # delivery | change


@dataclass
class Dataset:
    """A business record people may look up over time: its key, the columns shown, where versions come from. See config/datasets.yml."""
    id: str
    name: str
    key: list
    search: list = field(default_factory=list)
    measures: list = field(default_factory=list)
    context: list = field(default_factory=list)
    business_date: str = "BUSINESS_DATE"
    pipeline: str = ""
    now_table: str = ""
    now_layer: str = "staging"
    versions: list = field(default_factory=list)
    adjustment: dict = field(default_factory=dict)   # {type, old, new}: columns where a change file states what it corrected
    as_of: str = ""        # the column naming the date a row is a record of; when set, a change row is a version of a business
                           # date only when its as-of date is that date (a key that recurs every day, such as a position)
    changed_at: str = ""   # change-table column saying when the source made the change (shown, never compared)

    @property
    def columns(self) -> list:
        seen, out = set(), []
        for c in list(self.key) + list(self.search) + list(self.measures) + list(self.context) + [self.adjustment[k] for k in ("type", "old", "new") if self.adjustment.get(k)] + [self.as_of]:
            if not c:
                continue
            if c not in seen:
                seen.add(c); out.append(c)
        return out


@dataclass
class Settings:
    store_url: str = "sqlite:///./integration360.db"
    oracle_dsn: str = ""
    oracle_user: str = ""
    oracle_password: str = ""
    oracle_schema: str = ""
    staging_schema: str = ""   # the dbt target owner of the STG_* models; defaults to oracle_schema
    raw_schema: str = ""       # the owner of the RAW_* tables; defaults to oracle_schema
    # the staging layer (STG_* models) may live on another database: its own connection, defaulting to the control one
    staging_dsn: str = ""
    staging_user: str = ""
    staging_password: str = ""
    # the target layer (the marts) is a third connection; empty = mart counts off
    target_dsn: str = ""
    target_user: str = ""
    target_password: str = ""
    target_schema: str = ""
    target_writer: str = ""    # the user id the loads run as in the target (UPD_USER); counts only its rows when set
    tables: dict = field(default_factory=dict)
    airflow_url: str = ""
    airflow_user: str = ""
    airflow_password: str = ""
    airflow_token: str = ""
    event_archive: str = ""             # a folder the collector's file sink writes to: the independent event archive
    splunk_url: str = ""
    splunk_token: str = ""
    splunk_index: str = ""
    splunk_sourcetypes: str = ""
    splunk_search: str = ""
    airflow_db_url: str = ""            # the metadata database (a read replica), read-only; cheaper than the API
    dbt_artifacts: str = ""
    gateway_url: str = ""
    gateway_token: str = ""
    schema_registry_file: str = ""
    pipelines_file: str = "config/pipelines.yml"
    datasets_file: str = "config/datasets.yml"
    datasets: list = field(default_factory=list)   # Dataset rows; see config/datasets.yml
    restricted_columns: list = field(default_factory=list)
    webhook_secret: str = ""
    ingest_token: str = ""
    observe_every_s: int = 300
    stale_minutes: int = 90
    timezone: str = "America/New_York"
    oracle_clock: str = "utc"         # "utc" or "local": the clock the hub's registry timestamps are written on (RECEIVED_TS and the rest)
    alert_webhook: str = ""
    gate_system_event: str = "EDB"      # the system event that says the provider finished producing the day (event 2, batch-date flip)
    listener_stall_minutes: int = 20    # a partition with lag and no envelope for this long is stalled
    rules_file: str = "config/rules.yml"
    taxonomy_file: str = "config/taxonomy.yml"
    rules: dict = field(default_factory=dict)   # the parsed rules file; see config/rules.yml
    pipelines: list[Pipeline] = field(default_factory=list)

    # ---- what the rules file decides, with the environment allowed to override the numbers
    @property
    def thresholds(self) -> dict:
        t = dict(_DEFAULT_THRESHOLDS)
        t.update({k: v for k, v in (self.rules.get("thresholds") or {}).items() if k in t})
        t["stale_registry_minutes"] = self.stale_minutes
        t["listener_stall_minutes"] = self.listener_stall_minutes
        return t

    @property
    def accounting_domains(self) -> set:
        return {str(d).lower() for d in (self.rules.get("accounting_domains") or ["Accounting"])}

    @property
    def optional_feeds(self) -> set:
        """Active feeds the vendor does not send every day: not waited for, judged when they come."""
        return {str(f).strip().upper() for f in ((self.rules.get("files") or {}).get("optional_feeds") or [])}

    @property
    def side_tasks(self) -> set:
        """Tasks whose failure leaves the data as it was (documentation): reported, never a failed date."""
        return {str(t) for t in ((self.rules.get("transformation") or {}).get("side_tasks") or [])}

    @property
    def summary_tasks(self) -> set:
        """Tasks that only repeat another task's failure for the whole run, whichever pipeline it belonged to."""
        return {str(t) for t in ((self.rules.get("ingestion") or {}).get("summary_tasks") or [])}

    def shares_dag(self, p: Pipeline) -> bool:
        return any(o.id != p.id and o.channel == "file" and o.dag_id == p.dag_id for o in self.pipelines)

    @property
    def holidays(self) -> set:
        return {str(d)[:10] for d in ((self.rules.get("calendar") or {}).get("holidays") or [])}

    @property
    def weekend(self) -> set:
        names = (self.rules.get("calendar") or {}).get("weekend") or ["SAT", "SUN"]
        idx = {"MON": 0, "TUE": 1, "WED": 2, "THU": 3, "FRI": 4, "SAT": 5, "SUN": 6}
        return {idx[str(n)[:3].upper()] for n in names if str(n)[:3].upper() in idx}

    @property
    def sensitive_columns(self) -> list:
        return [str(x) for x in (self.rules.get("sensitive_columns") or [])]

    @property
    def event_rules(self) -> dict:
        return self.rules.get("events") or {}

    @classmethod
    def from_env(cls) -> "Settings":
        c_dsn, c_user, c_pw = oracle_connection(env("I360_ORACLE_DSN"), env("I360_ORACLE_USER"), env("I360_ORACLE_PASSWORD"))
        s_dsn, s_user, s_pw = oracle_connection(env("I360_STAGING_DSN"), env("I360_STAGING_USER"), env("I360_STAGING_PASSWORD"))
        t_dsn, t_user, t_pw = oracle_connection(env("I360_TARGET_DSN"), env("I360_TARGET_USER"), env("I360_TARGET_PASSWORD"))
        s = cls(
            store_url=env("I360_STORE_URL") or cp360_store_url() or "sqlite:///./integration360.db",
            oracle_dsn=c_dsn, oracle_user=c_user, oracle_password=c_pw,
            oracle_schema=env("I360_ORACLE_SCHEMA"),
            staging_schema=env("I360_STAGING_SCHEMA") or env("I360_ORACLE_SCHEMA"),
            raw_schema=env("I360_RAW_SCHEMA") or env("I360_ORACLE_SCHEMA"),
            staging_dsn=s_dsn or c_dsn, staging_user=s_user or c_user, staging_password=s_pw or c_pw,
            target_dsn=t_dsn, target_user=t_user, target_password=t_pw, target_schema=env("I360_TARGET_SCHEMA"),
            target_writer=env("I360_TARGET_WRITER"),
            tables={
                "file_schema_config": env("I360_T_FILE_SCHEMA_CONFIG", "FILE_SCHEMA_CONFIG"),
                "file_registry": env("I360_T_FILE_REGISTRY", "FILE_REGISTRY"),
                "submission": env("I360_T_SUBMISSION", "SUBMISSION"),
                "submission_status": env("I360_T_SUBMISSION_STATUS", "SUBMISSION_STATUS"),
                "micro_batch": env("I360_T_MICRO_BATCH", "MICRO_BATCH"),
                "gateway_log": env("I360_T_GATEWAY_LOG", "GATEWAY_LOG"),
                "schema_registry": env("I360_T_SCHEMA_REGISTRY", "SCHEMA_REGISTRY"),
                "date_control": env("I360_T_DATE_CONTROL", "BBH_BUSINESS_DATE_CONTROL"),
                "event_offset": env("I360_T_EVENT_OFFSET", "EVENT_OFFSET"),
                "system_event": env("I360_T_SYSTEM_EVENT", "SYSTEM_EVENT"),
            },
            airflow_url=env("AIRFLOW_API_URL").rstrip("/"), airflow_user=env("AIRFLOW_API_USER"), airflow_password=env("AIRFLOW_API_PASSWORD"),
            airflow_token=env("AIRFLOW_API_TOKEN"), airflow_db_url=env("AIRFLOW_DB_URL"),
            event_archive=env("I360_EVENT_ARCHIVE"), splunk_url=env("SPLUNK_URL").rstrip("/"), splunk_token=env("SPLUNK_TOKEN"), splunk_index=env("SPLUNK_INDEX"), splunk_sourcetypes=env("SPLUNK_SOURCETYPES"), splunk_search=env("SPLUNK_SEARCH"), dbt_artifacts=env("I360_DBT_ARTIFACTS"),
            gateway_url=env("I360_GATEWAY_URL").rstrip("/"), gateway_token=env("I360_GATEWAY_TOKEN"),
            schema_registry_file=env("I360_SCHEMA_REGISTRY_FILE"), pipelines_file=env("I360_PIPELINES_FILE", "config/pipelines.yml"),
            webhook_secret=env("I360_WEBHOOK_SECRET"), ingest_token=env("I360_INGEST_TOKEN"),
            observe_every_s=int(env("I360_OBSERVE_EVERY_S", "300") or 0), stale_minutes=int(env("I360_STALE_MINUTES", "90") or 90),
            timezone=env("I360_TIMEZONE", "America/New_York"), alert_webhook=env("I360_ALERT_WEBHOOK"),
            gate_system_event=env("I360_GATE_SYSTEM_EVENT", "EDB"), listener_stall_minutes=int(env("I360_LISTENER_STALL_MINUTES", "20") or 20),
        )
        s.rules_file = env("I360_RULES_FILE", "config/rules.yml")
        s.taxonomy_file = env("I360_TAXONOMY_FILE", "config/taxonomy.yml")
        s.rules = load_rules(s.rules_file)
        # the rules file sets the defaults; an environment variable, when present, wins
        if not env("I360_TIMEZONE") and s.rules.get("timezone"):
            s.timezone = str(s.rules["timezone"])
        s.oracle_clock = (env("I360_ORACLE_CLOCK") or str((s.rules.get("calendar") or {}).get("oracle_clock") or "utc")).lower()
        if s.oracle_clock not in ("utc", "local"):
            s.oracle_clock = "utc"
        th = s.rules.get("thresholds") or {}
        if not env("I360_STALE_MINUTES") and th.get("stale_registry_minutes") is not None:
            s.stale_minutes = int(th["stale_registry_minutes"])
        if not env("I360_LISTENER_STALL_MINUTES") and th.get("listener_stall_minutes") is not None:
            s.listener_stall_minutes = int(th["listener_stall_minutes"])
        if not env("I360_GATE_SYSTEM_EVENT") and (s.rules.get("gate") or {}).get("system_event"):
            s.gate_system_event = str(s.rules["gate"]["system_event"])
        s.pipelines = load_pipelines(s.pipelines_file, s.accounting_domains, s.optional_feeds)
        s.datasets_file = env("I360_DATASETS_FILE", "config/datasets.yml")
        s.datasets, s.restricted_columns = load_datasets(s.datasets_file)
        return s

    @property
    def tz(self) -> ZoneInfo:
        try:
            return ZoneInfo(self.timezone)
        except Exception:  # noqa: BLE001
            return ZoneInfo("UTC")

    def pipeline(self, dag_id: str) -> Pipeline | None:
        """By pipeline id first (exact), then by DAG id; several file pipelines may share one ingestion DAG, so a DAG id resolves to the first of them."""
        return next((p for p in self.pipelines if p.id == dag_id), None) or next((p for p in self.pipelines if p.dag_id == dag_id or (p.transformation_dag_id and p.transformation_dag_id == dag_id)), None)

    @property
    def dag_ids(self) -> list[str]:
        return sorted({d for p in self.pipelines for d in (p.dag_id, p.transformation_dag_id) if d})

    def sla_deadline(self, p: Pipeline, business_date: str) -> datetime | None:
        """The local-time deadline for a pipeline on a business date, as a naive UTC datetime, or None."""
        if not p.sla:
            return None
        hh, mm = (int(x) for x in p.sla.split(":")[:2])
        bd = date.fromisoformat(business_date)
        # pipelines that run overnight close on the next business day: a Friday's files are due Monday morning, not Saturday
        day = bd
        if p.channel in ("file", "outbound"):
            day = bd + timedelta(days=1)
            for _ in range(10):
                if day.weekday() not in self.weekend and day.isoformat() not in self.holidays:
                    break
                day += timedelta(days=1)
        local = datetime.combine(day, time(hh, mm), tzinfo=self.tz)
        return local.astimezone(ZoneInfo("UTC")).replace(tzinfo=None)

    def window_start(self, p: Pipeline, business_date: str) -> datetime | None:
        """When the business date's files start landing: the pipeline's window, else the calendar's delivery_from, as naive UTC.
        A file date's files land on the evening of that date; the cutoff (sla_deadline) is the next business morning."""
        w = p.window or str((self.rules.get("calendar") or {}).get("delivery_from") or "")
        if not w or p.channel not in ("file", "outbound"):
            return None
        try:
            hh, mm = (int(x) for x in w.split(":")[:2])
            local = datetime.combine(date.fromisoformat(business_date), time(hh, mm), tzinfo=self.tz)
        except ValueError:
            return None
        return local.astimezone(ZoneInfo("UTC")).replace(tzinfo=None)

    def planned_run(self, schedule: str, after: datetime | None, business_date: str) -> datetime | None:
        """The first run a cron schedule plans after `after` (naive UTC; Airflow crons are UTC unless the DAG says otherwise):
        only a plain five-field cron with a fixed minute and hour is read; anything else gives None."""
        parts = str(schedule or "").split()
        if len(parts) != 5 or not parts[0].isdigit() or not parts[1].isdigit():
            return None
        mm, hh = int(parts[0]), int(parts[1])
        start = after or datetime.combine(date.fromisoformat(business_date), time(0, 0))
        cand = datetime.combine(start.date(), time(hh, mm))
        for _ in range(4):
            if cand > start:
                return cand
            cand += timedelta(days=1)
        return None

    def registry_to_utc(self, ts):
        """A registry timestamp as naive UTC: unchanged when the hub writes UTC, shifted from the local zone when it writes local time."""
        if ts is None or self.oracle_clock != "local":
            return ts
        try:
            return ts.replace(tzinfo=self.tz).astimezone(ZoneInfo("UTC")).replace(tzinfo=None)
        except Exception:
            return ts

    def day_kind(self, business_date: str) -> str:
        """business | weekend | holiday for a date, by the calendar."""
        d = date.fromisoformat(business_date)
        if d.isoformat() in self.holidays:
            return "holiday"
        return "weekend" if d.weekday() in self.weekend else "business"


_DEFAULT_THRESHOLDS = {"stale_registry_minutes": 90, "listener_stall_minutes": 20, "box_open_minutes": 60, "submission_age_minutes": 240,
                       "divergence_mads": 3.0, "baseline_dates": 20, "minimum_baseline_dates": 5}


def load_rules(path: str) -> dict:
    p = config_path(path)
    if not p.exists():
        return {}
    doc = yaml.safe_load(p.read_text()) or {}
    return doc if isinstance(doc, dict) else {}


def load_datasets(path: str) -> tuple[list[Dataset], list[str]]:
    """The datasets file: (datasets, restricted column names). A dataset whose names are not identifiers is skipped with a
    warning rather than failing the service: the screen then says the dataset is not configured."""
    import logging
    import re
    IDENT = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]{0,127}$")
    p = config_path(path)
    if not p.exists():
        return [], []
    doc = yaml.safe_load(p.read_text()) or {}
    out: list[Dataset] = []
    bad = lambda names: [n for n in names if not IDENT.match(str(n or ""))]  # noqa: E731
    for row in doc.get("datasets") or []:
        try:
            key = [str(c).upper() for c in row.get("key") or []]
            srch = [str(c).upper() for c in row.get("search") or []]
            meas = [str(c).upper() for c in row.get("measures") or []]
            ctx = [str(c).upper() for c in row.get("context") or []]
            now = row.get("now") or {}
            vers = [DatasetSource(table=str(v["table"]).upper(), feed=str(v.get("feed") or ""), kind=str(v.get("kind") or "delivery").lower())
                    for v in row.get("versions") or []]
            adj = {k: str(v).upper() for k, v in (row.get("adjustment") or {}).items() if k in ("type", "old", "new") and v}
            as_of = str(row.get("as_of") or "").upper()
            changed_at = str(row.get("changed_at") or "").upper()
            names = key + srch + meas + ctx + list(adj.values()) + [str(now.get("table") or "X"), str(row.get("business_date") or "BUSINESS_DATE")] + [v.table for v in vers] + [c for c in (as_of, changed_at) if c]
            if not key or bad(names):
                logging.getLogger("integration360").warning("dataset %s skipped: bad identifiers %s", row.get("id"), bad(names) or "no key")
                continue
            out.append(Dataset(id=str(row["id"]), name=str(row.get("name") or row["id"]), key=key, search=srch, measures=meas, context=ctx,
                               business_date=str(row.get("business_date") or "BUSINESS_DATE").upper(), pipeline=str(row.get("pipeline") or ""),
                               now_table=str(now.get("table") or "").upper(), now_layer=str(now.get("layer") or "staging").lower(), versions=vers, adjustment=adj,
                               as_of=as_of, changed_at=changed_at))
        except (KeyError, TypeError, AttributeError) as e:
            logging.getLogger("integration360").warning("dataset %s skipped: %s", row.get("id") if isinstance(row, dict) else row, e)
    restricted = [str(c).upper() for c in doc.get("restricted") or []]
    return out, restricted


def load_pipelines(path: str, accounting_domains: set | None = None, optional_feeds: set | None = None) -> list[Pipeline]:
    p = config_path(path)
    if not p.exists():
        return []
    doc = yaml.safe_load(p.read_text()) or {}
    out = []
    for row in doc.get("pipelines") or []:
        out.append(Pipeline(
            id=str(row["id"]), dag_id=str(row.get("dag_id") or row["id"]), name=str(row.get("name") or row["id"]),
            channel=str(row.get("channel") or "file"), domain=str(row.get("domain") or "Non-accounting"),
            interfaces=tuple(str(x) for x in (row.get("interfaces") or [])), staging=tuple(str(x) for x in (row.get("staging") or [])),
            intermediate=tuple(str(x) for x in (row.get("intermediate") or [])), marts=tuple(str(x) for x in (row.get("marts") or [])),
            restatements=tuple(str(x) for x in (row.get("restatements") or [])),
            transformation_dag_id=str(row.get("transformation_dag_id") or ""),
            topic=str(row.get("topic") or ""), route=str(row.get("route") or ""), loader=str(row.get("loader") or ""), sla=str(row.get("sla") or ""),
            window=str(row.get("window") or ""), optional=tuple(i for i in (str(x).upper() for x in (row.get("interfaces") or [])) if i in (optional_feeds or set())), live=bool(row.get("live", True)),
            accounting=str(row.get("domain") or "Non-accounting").lower() in (accounting_domains or {"accounting"}),
        ))
    return out


_settings: Settings | None = None


def settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings.from_env()
    return _settings


def reset_settings(s: Settings | None = None) -> None:
    global _settings
    _settings = s
