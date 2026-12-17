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
| Oracle control schema | read-only, counts and states only | FILE_SCHEMA_CONFIG, FILE_REGISTRY, the held rows in staging (DQ_STATUS_CD FAIL), DATE_CONTROL |
| Event listener registries | read-only | micro-batch boxes, committed offsets per partition, the provider's system events |
| Outbound registry | read-only | submissions and every status observation about them |
| CP API gateway | its call log table, or its admin endpoint | calls per route, decisions, HTTP status, latency |
| Schema registry | a table or `config/schema_registry.yml` | interface contracts, so RAW drift is reported, not discovered in production |

What comes out: an estate board (channel by question), the per-pipeline run and
finding pages the CP 360 Run console reads, the exceptions of a date in three
classes (reject the file, hold the row, raise the exception), the
promised-against-loaded reconciliation, the gaps nobody reports (a file never
seen, a landing file no configuration claims, a listener partition stalled, a
transformation started before the files were in), schema drift, alerts, and
rollups by channel and date.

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
