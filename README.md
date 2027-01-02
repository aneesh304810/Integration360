# Integration 360

End-to-end observability, monitoring and error troubleshooting for the CP
Integration Hub: every inbound feed and every outbound feed, on all four
channels (files, events, APIs, outbound submissions), judged per business date
on three questions: is it complete, is it on time, is it correct.

It is the implementation of the Integration 360 design in CP 360 (44
components on six planes). It reads what already exists and never joins across
sources in SQL:

| Source | How | What it gives |
|---|---|---|
| Airflow | REST API pull, task callbacks push, and the task pods' structured events | runs, tasks, tries, the one error line of a failed task |
| dbt | run_results and manifest from the artifacts volume, or posted after `dbt build`, or the JSON log relayed as events | model and test results per node, failures, warnings |
| Oracle control schema | read-only, counts and states only | FILE_SCHEMA_CONFIG, FILE_REGISTRY, the held rows in staging (DQ_STATUS_CD FAIL), BBH_BUSINESS_DATE_CONTROL |
| Event listener registries | read-only | micro-batch boxes, committed offsets per partition, the provider's system events |
| Outbound registry | read-only | submissions and every status observation about them |
| CP API gateway | its call log table, or its admin endpoint | calls per route, decisions, HTTP status, latency |
| Schema registry | a table or `config/schema_registry.yml` | interface contracts, so RAW drift is reported, not discovered in production |

What comes out: the board at `/` (the CP 360 console's layout, drawn from this
service's own API: period tiles, needs attention, the day's board, the month grid,
search, and a pipeline page with its last 20 dates, run duration, bad records,
history, reconciliation and the run's exceptions and notes), the per-pipeline run and
finding pages the CP 360 Run console reads,
(`docs/board.png` shows the board on a synthetic estate), the exceptions of a date in three
classes (reject the file, hold the row, raise the exception), the
promised-against-loaded reconciliation, the gaps nobody reports (a file never
seen, a landing file no configuration claims, a listener partition stalled, a
transformation started before the files were in), schema drift, alerts, and
rollups by channel and date.

The whole picture, sources to readers, is drawn in `docs/architecture.svg`
(`docs/architecture.png` is the same drawing rendered); `docs/ARCHITECTURE.md`
walks through it plane by plane. `docs/RUNBOOK.md` takes the service from a
laptop to OpenShift step by step.

## Run it

```bash
make install            # a venv with the service and pytest
make test               # 39 tests against a synthetic estate, no Oracle, no Airflow needed
cp .env.example .env    # fill in what you have; everything is optional
make serve              # http://localhost:8080  (the estate page) and /docs (the API)
make observe            # one observation cycle from the command line
```

With nothing configured the service runs in push mode: wire the Airflow
callbacks (`integration/airflow/i360_callbacks.py`), the dbt post-run script
(`integration/dbt/i360_post_run.py`) or the log forwarder sink
(`integration/logging/`) and it fills up. With the Oracle DSN set it reads the
hub's registries directly. With `AIRFLOW_API_URL` and `I360_DBT_ARTIFACTS` set
it pulls as well. All three leave identical rows, so any mix is safe.

## Where the dbt artifacts come from

The task pods are ephemeral: their stdout goes to the cluster log collector,
to Splunk and, as a second sink, to this service's listener. So:

| Artifact | Where it is | How the service gets it |
|---|---|---|
| dbt run results (model and test outcomes per node) | the dbt JSON log in the pod's stdout, in Splunk, in the listener's stream | the listener reads `dbt --log-format json` as it is: `MainReportArgs` gives the business date, `NodeFinished` a model or test row, `EndOfRunSummary` the run's state; the pod labels the forwarder attaches give the DAG, run and task. Or the Splunk connector pulls the same lines by search since the last pull. |
| Airflow task outcomes | the task runner's lines in the same stream; the metadata database; the REST API | the listener, the database reader, the REST pull, or the callbacks |
| the loader's EVENT lines | the same stream | the listener, as they are |
| `manifest.json` (lineage) | not in the logs; produced by `dbt compile` in the image build | the CI step `integration/ci/post_manifest.py` posts it once per build, so lineage follows the deployed code version. The artifacts volume, when one exists, is read too. |

## Column lineage, with the bad data on it

The dbt manifest's compiled SQL is parsed once per manifest version (CTEs and
aliases resolved back to the source tables) and only the column edges and the
operation names are kept, never the SQL. The schema registry puts the file
columns in front of each RAW table, one to one by name, the way the loader
maps them. For a business date the graph then carries the day's bad data on
the columns it belongs to: rows held in staging on the required column that
held them, failing and warning tests on the column they guard, a quarantined
or absent file on every column of that file, and drift on the RAW column the
contract and the table disagree about. `GET /integration360/lineage/{dag}`
returns it in the shape CP 360's column-wire drawing reads, and
`/lineage/{dag}/trace?node=` walks one column up to its file and down to its
marts, and its `derivation` lists the column's own expression at each step
(composed through the model's CTEs, redacted; never the model's whole SQL).
Manifests arrive from the artifacts volume on each pull, or from the
post-run script with `--lineage`. Needs the `lineage` extra (sqlglot).

## Filling the store: the collection DAG, and the live fallback

Two ways fill the store, both through the same collection ledger (`i360_collection`):

- **`integration360_collect`**, the Airflow DAG in `integration/airflow/integration360_collect_dag.py`. Copy it into the DAGs
  folder beside the hub's DAGs and set `I360_API_URL` plus the shared secret or token as Airflow Variables (the same ones the
  callbacks use). Nightly, after the batch window, it collects today and yesterday: one mapped task per business date posts
  `POST /integration360/collect {dates:[d], mode, requested_by:"airflow"}` and the service pulls Airflow's metadata database (or
  REST), the dbt artifacts and the Oracle control, stage 2 and target schemas, observes the date and writes the ledger row. For
  the **initial load**, trigger it with conf `{"since_days": 60, "mode": "initial"}`: every business date in the window, one task
  each, so a rerun ("clear failed") picks up only the dates that failed. The same from a laptop: `integration360 collect --since-days 60 --mode initial`.
- **the in-process cycle** (`I360_OBSERVE_EVERY_S`), which now writes the same ledger row with mode `cycle`. Set it to 0 when
  the DAG is the collector, or keep both: the ledger shows which one last filled the store.

A correction is found by movement, not by the calendar. After the pull, the collection asks the registry which business dates
had a row change since the window start (a corrected file re-dropped into landing, a retry, an archive recovery) and takes the
business dates of the runs it pulled; those dates are observed again, however old, up to twenty per collection, so the verdict
for a date follows its fix the same night. The ledger row lists them as `reobserved`.

Each correction is also remembered. The observation keeps the registry row as last seen per file and date (`i360_file_state`)
and, when the row has changed at the next observation, writes an `i360_correction`: `corrected_file` (was quarantined or
failed, now archived, with the retry count), `reloaded` (archived again with another row count), `regressed` (was archived,
now not), or `rerun` (a second Airflow run for the date, with the previous run's state). `GET /integration360/corrections?days=&dag_id=&date=`
lists them, and every `/history` row carries `corrections`, `corrected_files` and `correction_kinds`, so the console can tag the
date and say which file was corrected and from what to what.

A business correction is different: it arrives as a new file for a new date and rewrites records of earlier dates, and the
registry sees only a normal file. For that, a pipeline names the stage 2 (or `@target`) tables to watch in `pipelines.yml` as
`restatements: [TABLE@UPDATED_COLUMN/BUSINESS_COLUMN]`; rows updated on the business date whose business column is earlier
are counted at each observation and recorded twice: `restated` on the later date (this load rewrote N rows of earlier dates,
carried by these files) and `restated_by` on each earlier date (N of its rows were rewritten by that later load). A position
booked with the wrong quantity and corrected four days later shows on both dates.

`GET /integration360/collection` is the ledger: the recent collections, each with its dates, what was pulled, how many verdicts,
and when it failed, at which step and why (redacted). It also says `live_fallback`: true when nothing has been collected yet,
the last collection failed or was partial, or it ended more than thirty hours ago (three cycles when the in-process scheduler
is on). While that is true the board and CP 360 say so, and a run page for a date the store does not have reads the connectors
directly, `GET /integration360/live/{dag_id}?date=`: the Airflow run and tasks, the file registry rows for the pipeline's
interfaces, the held rows per staging model, the stage 2 and target counts, and one status word. Nothing from a live read is
stored; the ledger stopping is itself the signal, so the DAG failing, or the service being down, turns the fallback on with no
extra wiring. The DAG's `verify` task fails the run while the ledger says fallback, so Airflow's own alerting sees it too.

## File ingestion analytics

`GET /integration360/files/summary?days=31&to=YYYY-MM-DD` reads the file registry for the window and FILE_SCHEMA_CONFIG, and
returns, read-only and in one call: daily health (archived, quarantined or failed, in progress, zero-row archives, success
rate, processing latency from received to archived), expected against received per business day (weekends and the calendar's
holidays are never expected), the error codes by count and the files each hits, the files most often failing, recurring
failures (same file, same code), the registry rows with retries at or above the threshold, files received days after their
business date, archived files whose file, trailer and RAW counts disagree, the configuration inconsistencies (an empty file
rejected although FILE_SCHEMA_CONFIG now allows zero rows for it), and the coverage both ways (configured but never seen,
seen but not configured). The thresholds are the `files:` block of `config/rules.yml`. Its
`optional_feeds` are the active feeds the vendor does not send every day: absent is fine, one that arrives is judged like
any other. Keep the list in step with `OPTIONAL_FEEDS` in the ingestion DAG. ARCHIVED counts as success and
QUARANTINED, FAILED and ARCHIVE_FAILED as failure.

## Reconciliation over a week or a month

`GET /integration360/recon/summary?from=YYYY-MM-DD&to=YYYY-MM-DD&dag_id=` answers which dates need a look, newest first: per
business date and file pipeline, the files arrived against expected, the rows promised, loaded, held and landed, and the
interfaces behind each gap (`missing`, `failed`, `unfinished`, or `rows` when loaded differs from promised). A file that has not
arrived is `waiting` until the pipeline's cutoff and `missing` after it. Weekends and holidays appear only when a file came for
them. At most 62 days, one query per table. `landed_mode: on_or_after` means the target keeps current state only, so `landed` is
the rows updated on or after the date, as in `/recon`, and must not be added up across dates. A table that could not be read is
named in `unreadable`. `/recon` is the same reconciliation for one date, interface by interface.

The verdict also checks that the rows reached the end. Once the transformation has succeeded, or the cutoff has passed, a date is
amber when an `INT_*` table holds fewer rows than its staging model passed, or when nothing landed in the target. Merged is
compared table by table (one staging model against the fullest of the pipeline's tables, several against the `INT_` table of
the same name; a table counted on its own date column is not compared). Landed only has to be above zero, since a load updates
only the rows that changed. The reason names the tables; `/recon` carries it as `downstream` with the tables that could not be
read under `unchecked`, and `/recon/summary` as the state `short`. A stage 2 table merged on a key without the business date
moves its rows to the latest date, so older dates read short: list such a table with its own date column (`TABLE@COLUMN`).

## The DAG as deployed

`GET /integration360/dag/{dag}?date=YYYYMMDD` reads the DAG Airflow actually
runs: the serialised DAG from the metadata database (or the REST task list),
with task types, edges, each task's dbt selector and the models it resolves to
in the latest manifest, laid out in levels, and the run's task states for the
date folded in. The board's DAG tab and CP 360's About tab and run page draw
it, so the picture is the deployed code, not the design.

## The store is the archive

Every structured event lands once in the store with a stable id; the runs,
tasks, tests and verdicts are derived from it and the replay endpoint rebuilds
them from it. Raw log text is never stored: the listener keeps the allowlisted
fields and one redacted detail line, which is why the store holds no client
data and Splunk stays the place for forensic search. In production the store
is CP 360's database (Integration 360 is part of CP 360; next to `CP_CATALOG_DB_DSN` no store setting is needed, and the `i360_*` tables CP 360 created are reused): `integration360 ddl` prints the
tables for the DBA to review, `init-store` creates them, and
`sql/i360_store_schema.sql` carries the grants. Retention is in `rules.yml`
(events 90 days, derived rows 13 months, notes forever) and the purge runs
once a day or with `integration360 purge`.

Durability is two layers: the collector retries into its buffer, and the
collector endpoint hands out a HEC acknowledgement id only after the rows are
written, so Vector can run with acknowledgements on. For what falls out of
the buffer, give the collector a second output to a file sink and point
`I360_EVENT_ARCHIVE` at it: the folder is ingested on every pull and
`integration360 replay --from <dir>` reads it in full, with the same dedupe.

## Connecting it: the admin

```bash
integration360 admin            # prompts for each connector's address, user id and password; secrets are not echoed;
                                # each one is tested on the spot; values go to .env (owner read/write only, ignored by git)
integration360 admin test       # re-test every connector
integration360 admin show       # the values, secrets shown only as "set"
```

The same thing as a page: `/integration360/admin` shows every connector's
state, takes the values, tests each one and applies it to the running service
without a restart. Changes need `I360_ADMIN_TOKEN` (HTTP Basic, any user name,
the token as the password); without it the page is read-only. On OpenShift the
values belong in the Secret object; the page then reports but cannot write.

Connectors: the service's store, the hub's Oracle control schema (read-only),
the Airflow metadata database (a read replica, preferred for runs and tasks)
and the Airflow REST API (for a failed task's log line), the dbt artifacts
volume, the CP API gateway, the landing folder, the schema registry, the
inbound signing secret and token, the alert webhook, and the admin token itself.

## The event listener

The task pods write one JSON object per event to stdout (the worker log
contract in `integration/logging/i360_events.py`). The cluster log forwarder
already sends that stream to Splunk; it sends the same stream to this service's
`/services/collector/event`, which speaks the HEC wire format, so no pod needs
a token or a network call. Every event has a stable id and lands once, a
redelivered or replayed event is counted as a duplicate, and the stored events
are the archive that `/integration360/events/replay` re-derives runs, tasks and
tests from. The loader's own `EVENT files_quarantined ...` lines are understood
unchanged.

The listener page (`/integration360/listener`) shows the hub's consumer itself:
committed offset against head per topic and partition, how long since the last
envelope, which partitions are stalled, the provider's system events for the
date, and the gate's two arms (every box LOADED and the end-of-day system event
received; or the file arm, expected daily interfaces minus archived is empty).

## API

Under `/integration360`: `health`, `sources`, `estate`, `pipelines`, `history`,
`rollups`, `search`, `runs/{dag}`, `findings/{dag}`, `badrows`, `files`,
`events`, `listener`, `outbound`, `api-calls`, `recon`, `exceptions`,
`taxonomy`, `schema/drift`, `alerts`, `notes/{dag}`, `views`, `events/stream`,
and the writes `note`, `views`, `observe`, `events/replay`, `ingest/airflow`,
`ingest/dbt`, `ingest/check`, `ingest/events`. The CP 360 Run console's client
reads the first group unchanged.

## What never leaves the sources

Counts, states, codes and identifiers. Never a row value from a RAW or staging
table beyond the columns a bad-rows request names, never SQL text, never a
credential or a host: every free-text field passes the redactor on the way in,
`.env` is ignored by git, and the test suite scans the repository for anything
that looks like one.

## The rules are files

Everything the service judges by is in `config/`: `pipelines.yml` (what each
date expects), `schema_registry.yml` (one contract per interface),
`taxonomy.yml` (every error code and what to do about it) and `rules.yml`
(thresholds, calendar, gate, domains, refused columns, the listener's
contract). A new feed, a layout change, a new pipeline or a new error code is
an edit to one of them, and `make validate` says whether the files still hold
together. `docs/RULES.md` walks through each kind of change.

See `docs/ARCHITECTURE.md` for the component map and `docs/DEPLOY.md` for
OpenShift.
