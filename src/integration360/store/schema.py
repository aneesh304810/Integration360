"""The service's own tables. Ingest rows (what Airflow, dbt and the checks reported)
and derived state (verdicts, rollups, alerts, saved views, notes). Portable
across SQLite and Oracle through SQLAlchemy Core; identifiers and counts only,
never a row value from the hub's data beyond the capped bad-row sample a check
itself posted."""
from __future__ import annotations

from sqlalchemy import Column, DateTime, Float, Index, Integer, MetaData, String, Table, Text

metadata = MetaData()

i360_run = Table(
    "i360_run", metadata,
    Column("run_key", String(200), primary_key=True),      # dag_id:run_id
    Column("dag_id", String(200), nullable=False),
    Column("run_id", String(200)),
    Column("business_date", String(10)),
    Column("state", String(20)),                           # running | success | failed | queued
    Column("source", String(20)),                          # airflow | dbt | check
    Column("started_at", DateTime),
    Column("ended_at", DateTime),
    Column("received_at", DateTime, nullable=False),
    Index("ix_i360_run_dag", "dag_id", "received_at"),
    Index("ix_i360_run_bd", "dag_id", "business_date"),
)

i360_task = Table(
    "i360_task", metadata,
    Column("task_key", String(300), primary_key=True),     # run_key:task_id:try[:map]
    Column("run_key", String(200), nullable=False),
    Column("dag_id", String(200), nullable=False),
    Column("task_id", String(200), nullable=False),
    Column("map_index", Integer),
    Column("state", String(20)),
    Column("try_number", Integer),
    Column("started_at", DateTime),
    Column("ended_at", DateTime),
    Column("duration_s", Float),
    Column("log_url", String(1000)),
    Column("error_code", String(100)),                     # the loader's code when the task reports one
    Column("error_detail", String(2000)),                  # the one line that matters, redacted
    Column("received_at", DateTime, nullable=False),
    Index("ix_i360_task_run", "run_key", "state"),
)

i360_test = Table(
    "i360_test", metadata,
    Column("test_key", String(400), primary_key=True),
    Column("run_key", String(200), nullable=False),
    Column("dag_id", String(200)),
    Column("business_date", String(10)),
    Column("rule_kind", String(30)),                       # dbt_test | dbt_model | dbt_freshness | great_expectations | soda | loader
    Column("node_id", String(400)),
    Column("model_name", String(200)),
    Column("test_name", String(400)),
    Column("column_name", String(200)),
    Column("status", String(20)),                          # pass | fail | warn | error | skipped
    Column("failures", Integer),
    Column("total_rows", Integer),
    Column("expected", String(400)),
    Column("observed", String(400)),
    Column("threshold", String(200)),
    Column("message", String(2000)),
    Column("severity", String(10)),
    Column("execution_s", Float),
    Column("bad_rows_json", Text),
    Column("received_at", DateTime, nullable=False),
    Index("ix_i360_test_dag", "dag_id", "business_date", "status"),
)

# ST-5 int360_annotation: a root cause and an action a person types against a finding or a date.
i360_event = Table(
    "i360_event", metadata,
    # One row per structured event the task pods emitted (the worker log contract): stable id, so a
    # replayed or redelivered event lands once. Fields are the allowlisted ones only; no SQL text, no record.
    Column("event_id", String(80), primary_key=True),
    Column("event_ts", DateTime),
    Column("received_at", DateTime, nullable=False),
    Column("source", String(20)),                          # hec | ingest | replay
    Column("correlation_id", String(120)),
    Column("business_date", String(10)),
    Column("target_system", String(60)),
    Column("dag_id", String(200)),
    Column("run_id", String(200)),
    Column("task_id", String(200)),
    Column("try_number", Integer),
    Column("map_index", Integer),
    Column("event", String(60), nullable=False),           # task_start | task_end | files_quarantined | raw_rows_loaded | dbt_node_finish | ...
    Column("status", String(20)),
    Column("duration_ms", Integer),
    Column("error_code", String(100)),
    Column("detail", String(1000)),                        # the one redacted line the event carried
    Index("ix_i360_event_dag", "dag_id", "business_date", "event_ts"),
    Index("ix_i360_event_corr", "correlation_id"),
)

i360_lineage_manifest = Table(
    "i360_lineage_manifest", metadata,
    Column("manifest_hash", String(40), primary_key=True),
    Column("dag_id", String(200)),
    Column("built_at", DateTime, nullable=False),
    Column("models", Integer), Column("columns", Integer), Column("edges", Integer),
    Column("unresolved_json", Text),                       # {model uid: why} for models whose columns could not be resolved
    Column("models_json", Text),                           # {model name: {uid, tags, fqn, stage}}: what a dbt selector resolves against
)

i360_lineage_node = Table(
    "i360_lineage_node", metadata,
    Column("node_key", String(500), primary_key=True),     # manifest_hash|node id
    Column("manifest_hash", String(40), nullable=False),
    Column("node_id", String(450), nullable=False),        # STAGE:TABLE:COLUMN
    Column("stage", String(8)),
    Column("table_name", String(200)),
    Column("column_name", String(200)),
    Column("model_uid", String(400)),
    Column("model_name", String(200)),
    Column("resource_type", String(20)),
    Column("required", Integer),                           # 1 when the DQ macro lists this column
    Column("tests_json", Text),                            # [{name, kind}]
    Index("ix_i360_lin_node", "manifest_hash", "table_name"),
)

i360_lineage_edge = Table(
    "i360_lineage_edge", metadata,
    Column("edge_key", String(950), primary_key=True),     # manifest_hash|from|to|kind
    Column("manifest_hash", String(40), nullable=False),
    Column("from_id", String(450), nullable=False),
    Column("to_id", String(450), nullable=False),
    Column("kind", String(12)),                            # direct | trim | ren | merge | phys
    Column("label", String(100)),
    Column("transform", String(200)),                      # operation names
    Column("expression", String(1000)),                    # the output column's own expression, redacted; never the model's whole SQL
    Column("model_uid", String(400)),
    Index("ix_i360_lin_edge", "manifest_hash"),
)

i360_note = Table(
    "i360_note", metadata,
    Column("note_id", String(40), primary_key=True),
    Column("dag_id", String(200), nullable=False),
    Column("business_date", String(10)),
    Column("finding_key", String(400)),
    Column("root_cause", String(2000)),
    Column("action", String(2000)),
    Column("author", String(100)),
    Column("created_at", DateTime, nullable=False),
)

# Data point time travel keeps no value: only the lookup, so every look at a business record is written down.
i360_value_lookup = Table(
    "i360_value_lookup", metadata,
    Column("lookup_id", String(40), primary_key=True),
    Column("user_id", String(100), nullable=False),
    Column("at", DateTime, nullable=False),
    Column("dataset", String(40), nullable=False),
    Column("business_date", String(10)),
    Column("business_key", String(400)),
    Column("tables", String(400)),
    Column("result_count", Integer),
    Column("decision", String(20), nullable=False),   # allowed | denied | unavailable
    Column("client", String(100)),
)

# ST-1 int360_verdict_snapshot: the three answers per pipeline and business date, as computed.
int360_verdict_snapshot = Table(
    "int360_verdict_snapshot", metadata,
    Column("verdict_key", String(260), primary_key=True),  # dag_id:business_date
    Column("dag_id", String(200), nullable=False),
    Column("pipeline_id", String(60)),
    Column("business_date", String(10), nullable=False),
    Column("channel", String(12)),
    Column("domain", String(20)),
    Column("completeness", String(12)),                    # complete | partial | missing | pending | unknown
    Column("timeliness", String(12)),                      # on_time | late | pending | unknown
    Column("correctness", String(12)),                     # clean | warning | failing | unknown
    Column("status", String(8)),                           # green | amber | red | none
    Column("closed", String(8)),                           # open | closed | n/a
    Column("failed_task", String(200)),
    Column("error_code", String(100)),
    Column("held_rows", Integer),
    Column("failing_checks", Integer),
    Column("warnings", Integer),
    Column("reason", String(400)),
    Column("detail_json", Text),
    Column("computed_at", DateTime, nullable=False),
    Index("ix_i360_verdict_bd", "business_date", "channel"),
)

# ST-2 int360_rollup_daily: one row per channel per business date.
int360_rollup_daily = Table(
    "int360_rollup_daily", metadata,
    Column("rollup_key", String(40), primary_key=True),    # business_date:channel
    Column("business_date", String(10), nullable=False),
    Column("channel", String(12), nullable=False),
    Column("pipelines", Integer),
    Column("green", Integer), Column("amber", Integer), Column("red", Integer), Column("none", Integer),
    Column("expected_files", Integer), Column("arrived", Integer), Column("loaded", Integer), Column("held_rows", Integer),
    Column("late", Integer), Column("open", Integer),
    Column("computed_at", DateTime, nullable=False),
)

# ST-3 int360_alert_log: what the alert evaluator raised, and where it was sent.
i360_verdict_history = Table(
    "i360_verdict_history", metadata,                       # every verdict a date ever had, appended when it changed: time travel reads this
    Column("history_key", String(300), primary_key=True),   # pipeline_id:business_date:computed_at (dag_id before pipelines shared a DAG)
    Column("dag_id", String(200), nullable=False),
    Column("pipeline_id", String(60)),                       # the pipeline judged; eleven file pipelines share one ingestion DAG
    Column("business_date", String(10), nullable=False),
    Column("status", String(8)),
    Column("completeness", String(12)),
    Column("timeliness", String(12)),
    Column("correctness", String(12)),
    Column("closed", String(8)),
    Column("failed_task", String(200)),
    Column("error_code", String(100)),
    Column("held_rows", Integer),
    Column("failing_checks", Integer),
    Column("reason", String(400)),
    Column("computed_at", DateTime, nullable=False),
    Index("ix_i360_vh_dag_bd", "dag_id", "business_date"),
)

i360_recon_history = Table(
    "i360_recon_history", metadata,                         # the counts through the stages as seen at each observation, appended when they changed
    Column("history_key", String(300), primary_key=True),   # pipeline_id:business_date:interface:observed_at
    Column("dag_id", String(200), nullable=False),
    Column("pipeline_id", String(60)),
    Column("business_date", String(10), nullable=False),
    Column("interface", String(100)),
    Column("status", String(30)),
    Column("promised", Integer),
    Column("loaded", Integer),
    Column("staged", Integer),
    Column("held", Integer),
    Column("passed", Integer),
    Column("merged", Integer),
    Column("landed", Integer),
    Column("ok", String(5)),
    Column("observed_at", DateTime, nullable=False),
    Index("ix_i360_rh_dag_bd", "dag_id", "business_date"),
)

i360_file_state = Table(
    "i360_file_state", metadata,                            # the registry row as last observed, per file and date: what a correction is measured against
    Column("state_key", String(120), primary_key=True),     # business_date:file_name
    Column("dag_id", String(200)),
    Column("business_date", String(10), nullable=False),
    Column("file_name", String(100), nullable=False),
    Column("status", String(30)),
    Column("error_code", String(100)),
    Column("retry_count", Integer),
    Column("file_row_count", Integer),
    Column("raw_row_count", Integer),
    Column("archive_ts", DateTime),
    Column("observed_at", DateTime, nullable=False),
    Index("ix_i360_file_state_bd", "business_date"),
)

i360_correction = Table(
    "i360_correction", metadata,                            # a backfill or correction seen on a business date: which file, what changed, when
    Column("correction_key", String(300), primary_key=True),
    Column("kind", String(30), nullable=False),             # corrected_file | reloaded | regressed | rerun
    Column("dag_id", String(200)),
    Column("business_date", String(10), nullable=False),
    Column("file_name", String(100)),
    Column("before_status", String(30)),
    Column("after_status", String(30)),
    Column("before_error_code", String(100)),
    Column("after_error_code", String(100)),
    Column("before_retry", Integer),
    Column("after_retry", Integer),
    Column("before_rows", Integer),
    Column("after_rows", Integer),
    Column("run_key", String(200)),
    Column("detail", String(600)),
    Column("detected_at", DateTime, nullable=False),
    Index("ix_i360_correction_dag_bd", "dag_id", "business_date"),
    Index("ix_i360_correction_at", "detected_at"),
)

i360_collection = Table(
    "i360_collection", metadata,
    Column("collection_id", String(60), primary_key=True),
    Column("mode", String(20), nullable=False),            # initial | scheduled | manual | cycle
    Column("requested_by", String(60)),                    # airflow | scheduler | api | cli
    Column("dates_json", Text),                            # the business dates observed
    Column("since", DateTime),                             # the pull window's start
    Column("started_at", DateTime, nullable=False),
    Column("ended_at", DateTime),
    Column("status", String(12), nullable=False),          # running | succeeded | partial | failed
    Column("pulled_json", Text),                           # {airflow_events, dbt_runs, manifests, ...}
    Column("sources_json", Text),                          # {source: {available, reason}} at the time
    Column("verdicts", Integer),
    Column("gaps", Integer),
    Column("error", String(1000)),                         # redacted; the failing step and the exception class
    Column("failed_step", String(60)),
    Index("ix_i360_collection_started", "started_at"),
)

int360_alert_log = Table(
    "int360_alert_log", metadata,
    Column("alert_key", String(300), primary_key=True),    # kind:dag_id:business_date[:what]
    Column("kind", String(30), nullable=False),            # red | gap | divergence | drift | stale
    Column("dag_id", String(200)),
    Column("business_date", String(10)),
    Column("severity", String(10)),
    Column("message", String(1000)),
    Column("sent_to", String(200)),
    Column("raised_at", DateTime, nullable=False),
    Column("cleared_at", DateTime),
)

# ST-4 int360_saved_view: a named address on the console a person keeps.
int360_saved_view = Table(
    "int360_saved_view", metadata,
    Column("view_id", String(40), primary_key=True),
    Column("name", String(120), nullable=False),
    Column("query", String(1000)),
    Column("owner", String(100)),
    Column("created_at", DateTime, nullable=False),
)
