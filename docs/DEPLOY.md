# Deploying

## Image

`deploy/Dockerfile` builds a non-root image with the Oracle driver. The store
defaults to SQLite on the `/data` volume; set `I360_STORE_URL` to Oracle before
running more than one replica.

## OpenShift

`deploy/openshift/integration360.yaml` carries a Secret, a ConfigMap, a
Deployment, a PVC, a Service and a Route, with placeholders in angle brackets.
Mount read-only, when they exist: the dbt artifacts volume (so the service can
pull run results) and the landing folder (so it can read trailers and spot
unclaimed files). Both are optional.

The service user on Oracle needs SELECT on the control schema's tables listed
in `sql/i360_expected_sources.sql` and on the staging models it is asked to
count. Nothing else.

## Four connections

The store (`I360_STORE_URL`), the control database (`I360_ORACLE_*`: FILE_SCHEMA_CONFIG, FILE_REGISTRY,
BBH_BUSINESS_DATE_CONTROL, the RAW tables), the stage 2 database (`I360_STAGING_*`: the STG_* views for held rows and the INT_* tables for rows
merged per date; empty = the control connection) and the target database (`I360_TARGET_*`, the marts counted per date; empty = off) are four
separate connections. No SQL joins across them; where staging and RAW are on different databases the bad-rows
join happens in memory. `docs/RUNBOOK.md` Part 3 has the table.

## Connectors

Run `integration360 admin` once on a workstation or in the pod to enter each
connector's address, user id and password; it tests each connection and
writes the secrets file. In OpenShift the same keys go into the Secret object
(see the manifest); the `/integration360/admin` page then shows the state of
every connector and tests them, but writes only where the secrets file is
writable. The Airflow metadata database is the cheapest source of runs and
tasks: give the service a read-only user on a replica
(`AIRFLOW_DB_URL`, driver `postgresql+psycopg`, installed with
`pip install "integration360[airflowdb]"`). The REST API is then needed only
for the one error line of a failed task; the listener supplies it as well.

## The store in CP 360's database

Integration 360 is part of CP 360, so its store is CP 360's database. Next to CP 360's
`CP_CATALOG_DB_DSN` the service needs no store setting: it uses that database, reuses the
`i360_run`, `i360_task`, `i360_test` and `i360_note` tables CP 360 created (same columns) and
adds the columns they lack on first start. To keep the store apart instead, set `I360_STORE_URL` to its database (Oracle, driver
`oracle+oracledb`) as the store owner. Review `integration360 ddl --dialect
oracle` with the DBA or let the service create the tables on first start;
`sql/i360_store_schema.sql` has the grants for the store owner and the
read-only source reader. Retention runs daily from `rules.yml`.

## When the artifacts are in the logs

With ephemeral task pods the run results are in the dbt JSON log, in
OpenShift and in Splunk, not on a volume. Either give the log forwarder this
service as a second output (the listener reads dbt's own JSON events and the
loader's lines as they are, with the pod labels as DAG, run and task) or
configure the Splunk connector (`SPLUNK_URL`, `SPLUNK_TOKEN`, `SPLUNK_INDEX`,
optionally sourcetypes and extra search terms) and the service searches the
index since its last pull. The manifest for column lineage is not in the
logs: post it from the image build with `integration/ci/post_manifest.py`
after `dbt compile`.

## Three ways in from the pipelines

1. **Airflow callbacks** (`integration/airflow/i360_callbacks.py`): add to
   `default_args` and to the DAG; posts one small record per task and run
   outcome, signed with `I360_WEBHOOK_SECRET` or a bearer token.
2. **dbt post-run** (`integration/dbt/i360_post_run.py`): the step after
   `dbt build`, posts run_results with a slim manifest.
3. **The event listener** (`integration/logging/`): the task pods write JSON
   events to stdout; the cluster log forwarder sends the stream to Splunk and to
   this service's HEC-compatible endpoint. The example forwarder in
   `clusterlogforwarder-sink.example.yaml` adds the second output; the token in
   its Secret is the service's `I360_INGEST_TOKEN`. The pods need no change
   beyond the contract library, and the loader's existing EVENT lines are
   already understood.

Pull mode (`AIRFLOW_API_URL`, `I360_DBT_ARTIFACTS`) is the fallback when none
of the three can be wired yet, and a check on them when they can.

## Checks after deployment

```
GET /integration360/health      ok, which sources are connected and why not
GET /integration360/sources     the same, in full
POST /integration360/observe    one cycle now; the verdicts and gaps it produced
GET /integration360/estate      the board for today
```

## What must not happen

No hostname, schema owner, credential or client value in this repository, in a
ConfigMap committed here, or in an event. Secrets through the Secret object.
The service reads Oracle read-only; grant nothing else.
