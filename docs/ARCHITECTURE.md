# Architecture

The design in CP 360 (Integration 360 · Design) names 44 components on six
planes. This is where each one lives in the code and what state it is in now.
"Built" means implemented and covered by the test suite against the synthetic
estate; "needs a source" means the code is complete and switches on the moment
its source is configured; "not owned" means the design placed it outside this
service.

## Presentation (UI)

The console lives in CP 360 (`Integration360Console.jsx`); this service serves
the data it reads and a minimal server-rendered estate page at `/` so it is
usable on its own.

| Id | Component | Here | State |
|---|---|---|---|
| UI-1 | EstateBoard | `GET /estate` and the root page | built |
| UI-2 | EventChannelView | `GET /events` (boxes, listener, system events, gate) | built |
| UI-3 | StandbyFileView | `GET /files` (expected against registry, landing trailers) | built |
| UI-4 | OutboundView | `GET /outbound` | built |
| UI-5 | ExceptionList | `GET /exceptions` | built |
| UI-6 | BusinessDateTimeline | `GET /history`, `GET /rollups` | built |
| UI-7 | LiveFlowBoard | `GET /events/stream` (the listener's events, by correlation id) | built; the live page is the console's |
| UI-8 | StageFunnel | `GET /recon` (promised, loaded, staged, passed, published) | built |
| UI-9 | ErrorTaxonomyView | `GET /taxonomy` | built |

## Read API (RTR)

| Id | Component | Module | State |
|---|---|---|---|
| API-1 | estate_router | `api/estate_router.py` | built |
| API-2 | event_router | `api/channel_routers.py` (`/events`), `api/listener_router.py` | built |
| API-3 | file_router | `api/channel_routers.py` (`/files`) | built |
| API-4 | loader_router | `api/channel_routers.py` (`/outbound`, `/api-calls`) | built |
| API-5 | exception_router | `api/exception_router.py` | built |
| API-6 | recon_router | `api/channel_routers.py` (`/recon`) | built |
| API-7 | process_router | `api/process_router.py` (`/runs`, `/findings`, `/badrows`) | built |
| API-8 | taxonomy_router | `api/exception_router.py` (`/taxonomy`) | built |
| | ingest (push) | `api/ingest_router.py`, `api/listener_router.py` | built |
| | health, sources, observe, drift | `api/health_router.py` | built |

## Source adapters (ADP)

One adapter per source. No SQL joins two of them; the join is in memory, in
the correlation service, on (dag_id, business_date).

| Id | Component | Module | State |
|---|---|---|---|
| ADP-1 | oracle_control_reader | `adapters/oracle_control_reader.py` | built; needs the Oracle DSN |
| ADP-2 | airflow_reader | `adapters/airflow_reader.py` (REST v1 pull, error line from the log tail) | built; needs AIRFLOW_API_URL, else push and the listener |
| ADP-2b | airflow_db_reader | `adapters/airflow_db_reader.py` (dag_run and task_instance from the metadata database, read-only replica) | built; needs AIRFLOW_DB_URL; preferred over the API for runs and tasks |
| | connector admin | `admin.py`, `api/admin_router.py`, `integration360 admin` | built |
| | column lineage | `lineage/build.py` (sqlglot over the manifest's compiled SQL), `lineage/graph.py` (the date overlay), `api/lineage_router.py` | built; needs a manifest with compiled SQL |
| ADP-3 | hub_reader | `adapters/hub_reader.py` (held rows per staging model, bad rows by file row number) | built; needs the Oracle DSN |
| ADP-4 | inbox_reader | `adapters/inbox_reader.py` | not owned (stub that says so) |
| ADP-5 | dbt_results_reader | `adapters/dbt_results_reader.py` | built; needs I360_DBT_ARTIFACTS, else push |
| ADP-6 | landing_trailer_reader | `adapters/landing_trailer_reader.py` (names and trailers only) | built; needs the read-only mount |
| ADP-7 | loader_status_reader | `adapters/loader_status_reader.py` (precedence applied) | built; needs the submission tables |
| ADP-8 | error_reader | `adapters/error_reader.py` (the taxonomy, three classes) | built |
| ADP-9 | dq_result_reader | `ingest/parse.py` (dbt tests, check engines) | built |
| ADP-10 | guardrail_reader | `adapters/gateway_reader.py` | built; needs the gateway log table or endpoint |
| | event_reader (boxes, listener offsets, system events) | `adapters/event_reader.py` | built; needs the event tables |
| | schema_registry_reader | `adapters/schema_registry_reader.py` | built; file or table |
| ADP-11 | splunk_reader | `adapters/splunk_reader.py` (the task pods' log stream by search) | built; needs SPLUNK_URL, SPLUNK_TOKEN, SPLUNK_INDEX |

## Shared services (SVC)

| Id | Component | Module | State |
|---|---|---|---|
| SVC-1 | correlation_service | `services/correlation.py` | built |
| SVC-2 | status_normalizer | `services/status_normalizer.py` | built |
| SVC-3 | redactor | `services/redactor.py` (passwords, tokens, URLs, hosts, addresses, long digit runs) | built |
| SVC-4 | status_precedence | `services/status_precedence.py` (poll over notify, terminal never regresses) | built |

## Observation engine (ENG)

| Id | Component | Module | State |
|---|---|---|---|
| ENG-1 | verdict_computer | `engine/verdicts.py` | built |
| ENG-2 | expectation_evaluator | `engine/expectations.py` (what each date expects, by when) | built |
| ENG-3 | cross_channel_reconciler | `engine/reconciler.py` | built |
| ENG-4 | gap_detector | `engine/gaps.py` | built |
| ENG-5 | rollup_builder | `engine/rollups.py` | built |
| ENG-6 | alert_evaluator | `engine/alerts.py` (log, or a webhook) | built; the destination is a deployment decision |
| ENG-7 | cadence_baseline | `engine/cadence.py` | built |
| ENG-8 | divergence_detector | `engine/cadence.py` | built |
| | gate evaluator (the two arms) | `engine/gate.py` | built |
| | observe cycle and scheduler | `engine/observe.py`, `engine/scheduler.py` | built |

## Store (STORE)

| Id | Component | Table | State |
|---|---|---|---|
| ST-1 | int360_verdict_snapshot | `int360_verdict_snapshot` | built |
| ST-2 | int360_rollup_daily | `int360_rollup_daily` | built |
| ST-3 | int360_alert_log | `int360_alert_log` | built |
| ST-4 | int360_saved_view | `int360_saved_view` | built |
| ST-5 | int360_annotation | `i360_note` | built |
| | ingest rows | `i360_run`, `i360_task`, `i360_test`, `i360_event` | built |

SQLite by default, Oracle through the same SQLAlchemy Core tables when
`I360_STORE_URL` says so.

## The observation cycle

1. **Pull** (if configured): Airflow runs and task instances since the last
   pull, with the one error line from a failed task's log; dbt artifacts newer
   than the watermark. Push and the listener arrive between cycles.
2. **Read the sources** for each business date: registry, held rows per
   staging model (each model once, however many pipelines share it),
   submissions, boxes, gateway calls, listener offsets, system events, date
   control.
3. **Correlate**: one context per pipeline. A pipeline sees only its own
   channel's evidence and only the interfaces, topic, loader or route it names.
4. **Evaluate the gate**: event arm (every box LOADED and the end-of-day system
   event received) and file arm (expected daily interfaces minus archived is
   empty), against DATE_CONTROL.
5. **Judge**: completeness, timeliness, correctness, status, open or closed, one
   reason line. An accounting date closes only when everything promised is
   loaded, nothing is failing, no row is held and nothing was rejected
   downstream. A warning-level check does not keep it open.
6. **Reconcile**: promised (trailer), loaded (RAW), staged, held, passed.
7. **Detect gaps**: no run past the deadline, a file expected and never seen, a
   landing file no configuration claims (or two claim), a feed rejected for
   zero rows that needs a business decision, a transformation started before
   all expected files were loaded, a box open too long, a submission without a
   terminal status, a stalled listener partition, the end-of-day system event
   missing past the cutoff, a registry row left in flight.
8. **Divergence** against the pipeline's own baseline (median absolute
   deviation over its last twenty green dates): duration, close time, rows.
9. **Drift**: each RAW table against the current contract.
10. **Alert** on red verdicts, gaps, divergences and drift, once per key; clear
    when the condition clears.

## Three classes of exception

| Class | What it is | Where it is caught | What happens |
|---|---|---|---|
| Reject the file | the file cannot be trusted, or the set only means something whole | the loader, before any row loads | one code, the whole file quarantined, the provider resends |
| Hold the row | the row is real but its context is missing | staging (DQ_STATUS_CD FAIL with reasons), or the provider's rejects on an outbound submission | held with its reason and its file row number; replays without a reload |
| Raise the exception | complete, valid and wrong | a check, a reconciliation, a person | the platform corrects it; the correction arrives as an amendment |

The taxonomy (`adapters/error_reader.py`) classifies every loader code, DQ
reason, submission status and gateway status into one of these, or
"technical" when the platform failed and the data is fine.

## What the first end-to-end run taught the design

The migration status of early December reported, from the first full run on
the development region: files that matched no configuration and were never
flagged; feeds rejected for zero rows with no decision on whether they may be
empty; RAW tables missing columns the vendor had added; transformation starting
on the business date rather than on all expected files arrived; the
ingestion-to-transformation handoff not yet wired. Each is now an explicit gap
or report in this service: `unmatched_file`, `ambiguous_file`,
`zero_rows_decision`, schema drift, `transform_on_incomplete`, and the gate's
file arm. The intake wrapper's duplicate and partial-file protection is
observed through the registry's claim states; an `INVESTIGATE` answer shows as
a stale registry row.
