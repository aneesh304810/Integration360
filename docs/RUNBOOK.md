# Runbook: from a laptop to OpenShift

Placeholders are in angle brackets. No hostname, user id, password or schema owner
belongs in this file or anywhere else in the repository: they go into the secrets
file on a laptop and into the Secret object on OpenShift.

## Part 1. Run it on a laptop

### 1.1 Prerequisites

- Python 3.11 or 3.12 (`python --version`)
- git
- For the Oracle connectors: nothing extra, the `oracledb` driver is pure Python (thin mode)
- For the Airflow metadata database: the `airflowdb` extra installs `psycopg`
- For column lineage: the `lineage` extra installs `sqlglot`

### 1.2 Get the code

```bash
git clone https://github.com/aneesh304810/Integration360.git
cd Integration360
git checkout claude/final-codebase-selection-f9tet0
```

### 1.3 Install

Windows (PowerShell):

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[test,oracle,airflowdb,lineage]"
```

macOS / Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[test,oracle,airflowdb,lineage]"
```

### 1.4 Prove the install before touching any connector

```bash
integration360 validate      # the four rule files agree with each other
pytest -q                    # the test suite; everything runs on SQLite, nothing reaches out
```

Both must be clean. `validate` is also what CI runs before a deploy.

### 1.5 Enter the connectors

```bash
integration360 admin                 # prompts for each connector; tests each; writes .env (mode 0600)
integration360 admin test            # re-test everything in .env
integration360 admin show            # the values, masked
integration360 admin --only oracle,airflow_db   # just those two
```

What to enter, in the order the prompt asks:

| Connector | What it needs | Leave empty when |
|---|---|---|
| store | `I360_STORE_URL`; keep the SQLite default on a laptop | always fine on a laptop |
| oracle | the control connection: DSN `<host>:<port>/<service>` or the whole `oracle+oracledb://user:password@host:port/service` URL, read-only user, password, the control and RAW owners | you have no Oracle reach from the laptop |
| staging | the staging database: DSN, read-only user, password, the staging owner | stage 2 is on the control database |
| target | the target database: DSN, read-only user, password, the mart owner | you do not want mart counts yet |
| airflow_db | `postgresql+psycopg://<ro-user>:<password>@<replica-host>:5432/airflow` | no read replica yet (the REST API is then used) |
| airflow | the webserver URL and a user/password or token | the metadata database is connected |
| dbt | the artifacts folder holding `<dag_id>/target/run_results.json` | the artifacts are in the logs (listener or Splunk) |
| splunk | search head URL, token, index | the forwarder has a second output to this service |
| archive | the folder the collector's file sink writes to | no file sink |
| gateway | the call-log URL and token, when it is not a table | the `GATEWAY_LOG` table is readable through oracle |
| landing | a read-only path to the landing folder | not mounted on the laptop |
| ingest | `I360_INGEST_TOKEN` or `I360_WEBHOOK_SECRET` | nothing pushes to the laptop |
| admin | `I360_ADMIN_TOKEN`, to allow saving from the web page | you only use the CLI |

The `.env` file is gitignored. Never copy its values into a chat, a ticket or a commit.

### 1.6 Start the service

```bash
integration360 serve --port 8080
```

Then open:

| URL | What you see |
|---|---|
| http://localhost:8080/ | the estate board for today |
| http://localhost:8080/integration360/admin | every connector: state, last test, test again, apply |
| http://localhost:8080/integration360/health | ok, and which sources are connected and why not |
| http://localhost:8080/integration360/sources | the same, in full |
| http://localhost:8080/docs | the API |

With no connectors the board is empty but the service is up. That is the correct
state for a first start.

### 1.7 One observation cycle by hand

```bash
integration360 observe                 # one cycle now: verdicts and gaps for today
integration360 pull --since-minutes 60 # Airflow runs and dbt artifacts from the last hour
integration360 sources                 # which sources answered
```

### 1.8 The board, and the CP 360 console

The service's own board is at `http://localhost:8080/`: the CP 360 console's layout
drawn from this service's API. Period tiles (pipelines, runs, failed runs, dates
still open, bad records, red to green), needs attention, the day's board by
channel, the month grid, search; a page per pipeline with its last 20 dates, run
duration, bad records, history, reconciliation and what it is expected to deliver;
a page per run with the three answers, what happened, the date's exceptions and
notes.

Integration 360 lives under CP 360 as two pages in the Operate section: **Integration
360 - Run** (the console: pipelines, history, findings, lineage, notes) and **Integration
360 - Admin** (every connector of this service: state after the last test, fields for
the address, user id and password, Test, Save & apply behind `I360_ADMIN_TOKEN`). A
connector that is off or failing shows how to connect it; while no pipeline reports, the
Run console shows a banner naming the sources that are and are not connected, with a link
to the Admin page. Both pages read this service, so start the CP 360 UI
(`cp360-base-final/ui`) with its Integration 360 base pointed at it. Its dev server
proxies `/i360` to port 8080:

```powershell
$env:VITE_I360_API_BASE = "/i360"; npm run dev      # macOS/Linux: VITE_I360_API_BASE=/i360 npm run dev
```

The console's LIVE chip then counts the pipelines that have reported, and the
Lineage tab shows the live column graph. Saving from the Admin page needs the
service's `I360_ADMIN_TOKEN`; entered once in the page, it is kept in the browser
session only.
## Part 2. Push the change to OpenShift

### 2.1 Decide the branch

The work is on `claude/final-codebase-selection-f9tet0`. Either open a pull request
into `main` and deploy from `main`, or deploy from the branch for RD. The image
tag should name the commit (`git rev-parse --short HEAD`) so the running pod can
always be traced to the code.

### 2.2 Build the image

Option A, the team's Jenkins pipeline (preferred: the same path as the Airflow and
dbt images). The job needs only:

- Dockerfile: `deploy/Dockerfile`
- build context: the repository root
- tag: `<registry>/<team>/integration360:<git-sha>`

Option B, a laptop with Docker or Podman, for RD:

```bash
docker build -f deploy/Dockerfile -t <registry>/<team>/integration360:<git-sha> .
docker login <registry>
docker push <registry>/<team>/integration360:<git-sha>
```

Option C, let OpenShift build it (no Docker on the laptop):

```bash
oc login <cluster-api-url>
oc project <namespace>
oc new-build --name integration360 --binary --strategy docker
oc start-build integration360 --from-dir . --follow
# the image is then imagestream integration360:latest in the namespace
```

The image installs the Oracle driver, runs as user 1001, listens on 8080, and
defaults its store to SQLite on `/data`.

### 2.3 Prepare the manifest

```bash
cp deploy/openshift/integration360.yaml /tmp/i360.yaml     # work on a copy; never commit the filled copy
```

Fill every `<placeholder>`:

| Object | Key | Value |
|---|---|---|
| Secret | `I360_ORACLE_USER`, `I360_ORACLE_PASSWORD` | the read-only user on the hub control schema |
| Secret | `I360_INGEST_TOKEN` | a token you generate; the same value goes to the log forwarder and the Airflow callbacks |
| Secret | `AIRFLOW_DB_URL` | the read-replica URL, when there is one |
| Secret | `AIRFLOW_API_TOKEN` | only if pull mode over REST is wanted |
| Secret | `I360_ADMIN_TOKEN` | only if the admin page should be able to save |
| ConfigMap | `I360_ORACLE_DSN`, `I360_ORACLE_SCHEMA` | DSN and the control-schema owner |
| ConfigMap | `I360_STAGING_DSN` | the staging database, when stage 2 is not on the control database; remove the key otherwise |
| ConfigMap | `I360_TARGET_DSN`, `I360_TARGET_SCHEMA` | the target database and mart owner; remove to turn mart counts off |
| Secret | `I360_STAGING_USER`, `I360_STAGING_PASSWORD`, `I360_TARGET_USER`, `I360_TARGET_PASSWORD` | the read-only users on those databases |
| ConfigMap | `AIRFLOW_API_URL` | the in-cluster webserver service, or remove the key |
| ConfigMap | `I360_STORE_URL` | keep SQLite for RD, or CP 360's database URL, or omit it and set `CP_CATALOG_DB_DSN` as CP 360 does (see 2.6) |
| Deployment | `image` | the tag you pushed, or the imagestream from option C |
| Deployment | `<dbt-artifacts-pvc>`, `<landing-pvc>` | the existing claims, or delete those two volumes and mounts |
| everything | `<namespace>` | the project |

Better than typing secrets into the file: create the Secret from the command line
and delete the Secret block from the copy.

```bash
oc create secret generic integration360-secrets \
  --from-literal=I360_ORACLE_USER=<ro-user> \
  --from-literal=I360_ORACLE_PASSWORD=<password> \
  --from-literal=I360_INGEST_TOKEN=$(openssl rand -hex 32) \
  --from-literal=AIRFLOW_DB_URL='postgresql+psycopg://<ro-user>:<password>@<replica-host>:5432/airflow'
```

### 2.4 Apply

```bash
oc apply -f /tmp/i360.yaml
oc rollout status deployment/integration360
oc get route integration360 -o jsonpath='{.spec.host}{"\n"}'
```

### 2.5 Check

```bash
HOST=$(oc get route integration360 -o jsonpath='{.spec.host}')
curl -s https://$HOST/integration360/health | python -m json.tool
curl -s https://$HOST/integration360/sources | python -m json.tool
curl -s -X POST https://$HOST/integration360/observe | python -m json.tool
oc logs deployment/integration360 --tail=100
```

`health` says ok and lists every source as connected or not, with the reason.
`observe` runs one cycle and returns the verdicts and gaps it produced. The board
is at `https://$HOST/`, the admin page at `https://$HOST/integration360/admin`.

### 2.6 Move the store to CP 360's database (before a second replica)

```bash
integration360 ddl --dialect oracle > /tmp/i360_store.sql   # review with the DBA
```

Grants are in `sql/i360_store_schema.sql`. Then set `I360_STORE_URL` in the
ConfigMap to `oracle+oracledb://<store-owner>:<password>@<host>:<port>/?service_name=<service>`
(the password part belongs in the Secret, so move the whole key there), and
`oc rollout restart deployment/integration360`. Tables are created on first start
if the DBA did not run the DDL. Retention runs daily from `rules.yml`.

### 2.7 Wire the three ways in

1. **The log forwarder** (no change on the task pods). Add the second output from
   `integration/logging/clusterlogforwarder-sink.example.yaml` to the cluster's
   ClusterLogForwarder; its Secret carries `I360_INGEST_TOKEN`; the URL is the
   in-cluster service `http://integration360.<namespace>.svc:8080/services/collector/event`.
2. **Airflow callbacks**. Copy `integration/airflow/i360_callbacks.py` into the
   DAG folder, add it to `default_args` and the DAG, set `I360_URL` and
   `I360_INGEST_TOKEN` on the Airflow deployment.
3. **dbt post-run and the manifest**. Add `integration/dbt/i360_post_run.py` as the
   step after `dbt build`; in the dbt image build, after `dbt compile`, run
   `integration/ci/post_manifest.py` so the column lineage is current.

Any one of the three is enough to start; all three leave identical rows.

### 2.8 Roll back

```bash
oc rollout undo deployment/integration360
```

The store is unaffected by a rollback; derived rows can always be rebuilt from the
events with `integration360 replay --from <archive>` or by the next pull.

## Part 3. Four connections, and where each piece of SQL runs

The service opens four Oracle connections, each to its own database or schema,
and no SQL statement ever joins across two of them. Set each one on its own;
the settings already keep them apart.

| Connection | What is there | Settings | Access |
|---|---|---|---|
| 1. Store: CP 360's database | the service's own tables `i360_*`, `int360_*`; the four CP 360 already created are reused, missing columns added on first start | `I360_STORE_URL`, or nothing next to CP 360's `CP_CATALOG_DB_DSN`, which the service then uses | owns and writes |
| 2. Control: stage 1 | `FILE_SCHEMA_CONFIG`, `FILE_REGISTRY`, `BBH_BUSINESS_DATE_CONTROL`, the channel tables, the `RAW_*` tables | `I360_ORACLE_DSN`, `I360_ORACLE_USER`, `I360_ORACLE_PASSWORD`; owners `I360_ORACLE_SCHEMA`, `I360_RAW_SCHEMA` | SELECT only |
| 3. Stage 2 | the `STG_*` views with `DQ_STATUS_CD` and `DQ_FAIL_REASON_CDS` (held rows), and the `INT_*` tables: incremental merge, one `BUSINESS_DATE` per row, no DQ columns (rows merged) | `I360_STAGING_DSN`, `I360_STAGING_USER`, `I360_STAGING_PASSWORD`; owner `I360_STAGING_SCHEMA`; the `INT_*` tables per pipeline in `pipelines.yml` under `intermediate:`; empty = the control connection | SELECT only |
| 4. Target: stage 3 | current-state tables and views keyed by `UPD_DATE` and `UPD_USER`, with no business date; `landed` is the rows updated on or after the business date, by the loading user when `I360_TARGET_WRITER` is set, with the table's total beside | `I360_TARGET_DSN`, `I360_TARGET_USER`, `I360_TARGET_PASSWORD`; owner `I360_TARGET_SCHEMA`; the loading user id `I360_TARGET_WRITER`; the tables per pipeline in `pipelines.yml` under `marts:`; empty = mart counts off | SELECT only |

When stage 2 is on another database than control, the bad-rows page reads the
failed keys from the `STG_*` view and the RAW columns from control, and joins
them in memory; the health page says so under the hub reader. When both point at
the same database and user, the join stays in SQL.

The reconciliation row for a pipeline then reads, left to right: promised (the
trailer), loaded (`RAW_ROW_COUNT`), staged and held (the `STG_*` view), passed
(staged minus held), merged (the `INT_*` tables for the date) and landed (the
marts' rows updated since the date, with the marts' total beside). Merged below
passed is rows the merge dropped, and nothing landed at all is a load that did
not reach the target: either turns the verdict amber once the transformation is
done. Landed is not expected to equal merged: a
current-state merge updates only the rows that changed, so landed is the day's
change and the total is the state.

With `integration360 admin`, the connectors are `store`, `oracle` (control),
`staging` and `target`, in that order; each is tested on the spot. In OpenShift
the DSNs and owners go in the ConfigMap and the users and passwords in the Secret.

The schemas behind those connections:

| Schema | Owner | What is in it | How the service connects | Access |
|---|---|---|---|---|
| CP 360's schema (the store) | the CP 360 application user | the service's own tables: `i360_*`, `int360_*`, beside CP 360's | `I360_STORE_URL`, or `CP_CATALOG_DB_DSN` | owns and writes |
| the loader's control schema | the hub's control-schema owner | `FILE_SCHEMA_CONFIG`, `FILE_REGISTRY`, `MICRO_BATCH`, `EVENT_OFFSET`, `SYSTEM_EVENT`, `SUBMISSION`, `SUBMISSION_STATUS`, `GATEWAY_LOG`, `SCHEMA_REGISTRY`, `BBH_BUSINESS_DATE_CONTROL`, the `RAW_*` tables | `I360_ORACLE_DSN` + `I360_ORACLE_USER`, with `I360_ORACLE_SCHEMA` as the owner prefix | SELECT only |
| the stage 2 schema | the dbt target owner | the `STG_*` views (DQ status per row) and the `INT_*` tables (merged rows per `BUSINESS_DATE`) | the staging connection, with `I360_STAGING_SCHEMA` as the owner prefix | SELECT only |
| the RAW schema | the loader's owner, often the control schema itself | the `RAW_*` tables the bad-rows sample joins to | the control connection, with `I360_RAW_SCHEMA` as the owner prefix | SELECT only |
| the mart schema | the target owner | the mart tables listed under `marts:` | the target connection, with `I360_TARGET_SCHEMA` as the owner prefix for names without one | SELECT only |

The store URL and the reader DSN are independent settings, so the Integration 360
store (CP 360's database) may sit in the same Oracle instance as the control schema or in a
different one. Nothing in the service joins across them: every join happens in
memory.

Three pieces of SQL, three different logins:

| SQL | Run as | Run where | When |
|---|---|---|---|
| the output of `integration360 ddl --dialect oracle` | the CP 360 application user | CP 360's schema | before first start, if the DBA wants to review it; otherwise skip it, the service creates the tables it lacks on first start and adds missing columns to the four CP 360 already has |
| `sql/i360_store_schema.sql` | a DBA with grant rights | the instance(s) holding the three schemas | once, before the service users can connect |
| `sql/i360_expected_sources.sql` | the control-schema owner | the loader's control schema | only if the hub does not yet have the event, outbound and API channel tables; each CREATE is guarded, so it is harmless where a table exists |

### 3.1 The store DDL

```bash
integration360 ddl --dialect oracle > i360_store.sql
```

Open it in SQL Developer or `sqlplus` connected **as the store owner** and run it.
It creates only the service's tables, in that owner's schema. Never run it in the
control schema. If nobody needs to review it, do not run it at all: on first start
the service creates the same tables when the store owner has `CREATE TABLE`.

### 3.2 The grants

`sql/i360_store_schema.sql` is for the DBA. Fill the placeholders:

| Placeholder | Meaning |
|---|---|
| `<i360_store_owner>` | the store owner: CP 360's application user when the store is CP 360's database |
| `<i360_reader>` | the read-only user the service uses for the control and staging schemas |
| `<control_owner>` | the owner of `FILE_SCHEMA_CONFIG`, `FILE_REGISTRY` and the channel tables |
| `<staging_owner>` | the dbt target owner of the `STG_*` models |
| `<tablespace>` | where the store's tables live |

The store owner gets `CREATE SESSION`, `CREATE TABLE`, `CREATE SEQUENCE` and a
quota, nothing on anyone else's schema. The reader gets `SELECT` on exactly the
tables and models the service reads: add one `GRANT SELECT` per staging model and
RAW table named in `config/pipelines.yml`. The store owner and the reader can be
one user if the team prefers; two keeps the write grant away from the hub's data.

### 3.3 The expected sources

`sql/i360_expected_sources.sql` documents, in DDL form, the columns the readers
select from the control schema. The loader's two tables exist already. The others
come with the event, outbound and API channels. Run it as the control-schema owner
only when the hub has not built them yet. If the hub names a table differently,
do not create a duplicate: set the matching `I360_T_*` variable instead.

### 3.4 What this means for each setting

| Setting | Points at |
|---|---|
| `I360_STORE_URL` | the store; empty next to `CP_CATALOG_DB_DSN` means CP 360's database. Explicit form: `oracle+oracledb://<store_owner>:<password>@<host>:<port>/?service_name=<service>` |
| `I360_ORACLE_DSN`, `I360_ORACLE_USER`, `I360_ORACLE_PASSWORD` | the instance holding the control schema, as the reader |
| `I360_ORACLE_SCHEMA` | the control-schema owner, the prefix on every control-table name |
| `I360_STAGING_DSN`, `I360_STAGING_USER`, `I360_STAGING_PASSWORD` | the database holding the `STG_*` models, when it is not the control one |
| `I360_STAGING_SCHEMA` | the staging owner, the prefix on every `STG_*` model; empty means the control schema |
| `I360_RAW_SCHEMA` | the RAW owner, the prefix on every `RAW_*` table; empty means the control schema |
| `I360_TARGET_DSN`, `I360_TARGET_USER`, `I360_TARGET_PASSWORD` | the database holding the marts |
| `I360_TARGET_SCHEMA` | the mart owner, the prefix on marts named without one |
| `I360_TARGET_WRITER` | the user id the loads write as in the target (`UPD_USER`); with it set, only that user's rows count as landed. A user id, so it lives in the environment or the Secret, never in a file |
| `intermediate` and `target` in `rules.yml` | each layer's date column and how it is compared: stage 2 `BUSINESS_DATE` equals the date; stage 3 `UPD_DATE` on or after the date, with `UPD_USER` as the writer column |

The schema names themselves are entered with `integration360 admin` (the Oracle connector asks for all three) or put in the ConfigMap; they are never written into the repository.

On a laptop none of this is needed: the store is a SQLite file and the reader is
whatever read-only account the DBA has already granted.

Order on OpenShift: the DBA runs the grants; you put the store URL and the reader
credentials in the Secret; the pod starts and the tables appear in the store
owner's schema; `GET /integration360/health` reports the store and the Oracle
reader as connected.

## If the admin reports a failure

| Message | Cause | Fix |
|---|---|---|
| `store does not answer: ORA-12505` or `DatabaseError` on an Oracle store | the URL ends in `/<name>` and SQLAlchemy read the name as a SID | current builds rewrite `/<name>` to `/?service_name=<name>`; on an older checkout write the URL with `/?service_name=<service>` |
| `No module named 'cx_Oracle'` on the store | the store URL starts with `oracle://`, which SQLAlchemy reads as the cx_Oracle driver | write it as `oracle+oracledb://<user>:<password>@<host>:<port>/?service_name=<service>`; current builds read a plain `oracle://` that way automatically |
| `oracledb is not installed` | the Oracle extra was not installed | `pip install -e ".[oracle]"` in the virtual environment |
| `DatabaseError` or `OperationalError` on a connection | wrong DSN, user or password, or no network path to that database | re-run `integration360 admin --only oracle` (or `staging`, `target`, `store`) and re-enter; check the DSN as `<host>:<port>/<service>` |
| `not readable` after `connected` on staging or target | the connection works but the first model or mart is not granted or not named as in `pipelines.yml` | ask the DBA for `GRANT SELECT` on it, or fix the name and owner |
| a connector shows old wording or a missing field | the laptop checkout is behind the branch | `git pull`; the editable install picks the code up without reinstalling |

## Checklist: the order of operations

- [ ] DBA runs the grants from `sql/i360_store_schema.sql` with the five placeholders filled
- [ ] Store owner reviews and runs the output of `integration360 ddl --dialect oracle`, or leaves it to first start
- [ ] Image built and tagged with the commit, by Jenkins or one of the two fallbacks
- [ ] Secret created from the command line: reader user and password, ingest token, Airflow database URL
- [ ] Manifest copy filled: DSN, the three schema owners, Airflow URL, store URL, image, PVC names, namespace
- [ ] `oc apply`, rollout green, route known
- [ ] `GET /integration360/health` reports the store and the Oracle reader connected
- [ ] `POST /integration360/observe` returns verdicts for today
- [ ] One of the three ways in wired; the forwarder's second output first when it can be
- [ ] CP 360 console's API base pointed at the route; Run console and Lineage tab show live rows
- [ ] Before a second replica: store moved to CP 360's database

## What must not happen

- No filled manifest, `.env`, or secret in a commit.
- The reader is read-only; the service never writes to the control or staging schema. It writes only to its own schema.
- The image tag names a commit; `latest` only in RD.


## Part 5. Fill the store: the initial load and the nightly collection

The service observes what the connectors show it, but only when something asks. Two things ask, both recorded in the collection ledger:

1. **Initial load, once.** From the laptop that has the connectors configured, or from a one-off Job in the namespace:

   ```bash
   integration360 collect --since-days 60 --mode initial
   ```

   Sixty business dates back, one observation per date, the pull window the same. It prints one line per collection:
   `succeeded col_... dates=61 verdicts=... gaps=...`, or `failed` with the step and the (redacted) reason. The board's dashboard shows
   "COLLECTED · initial by cli" when it is done.

2. **Nightly, by Airflow.** Copy `integration/airflow/integration360_collect_dag.py` into the DAGs folder (the same git-synced folder the
   hub's DAGs live in) and set three Airflow Variables: `I360_API_URL` (the service, by its in-cluster name and port), and either
   `I360_WEBHOOK_SECRET` or `I360_INGEST_TOKEN`, matching the service's. The DAG runs at 12:00 UTC on weekdays (`I360_COLLECT_CRON` to
   change it): `plan` picks today and yesterday, `collect_date` posts one date each, `verify` reads the ledger and fails the run if the
   service is in live fallback. To backfill from Airflow instead of the laptop, trigger the DAG with conf `{"since_days": 60, "mode": "initial"}`.

What to expect on the pages:

| Ledger state | Dashboard | Run page for an uncollected date |
|---|---|---|
| last collection succeeded | one quiet line: who collected, when, how many verdicts and dates | the stored verdict, as usual |
| nothing collected yet, last one failed or partial, or older than 30 hours | amber banner "Reading the connectors live", with the failed step and reason | "Live from the connectors": the Airflow run and tasks, the registry rows, held rows and counts read at that moment, marked NOT COLLECTED |

A failed `collect_date` task: open its log, which has the service's one-line reason (a connector down, a schema the account cannot read),
fix that in Admin or with the DBA, then clear the failed task; only that date is collected again. Nothing from a live read is kept, so once the
date is collected the page switches to the stored verdict by itself.
