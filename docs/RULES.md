# The rules, and how to change them

Everything Integration 360 judges by lives in four files under `config/`.
A change to any of them is a configuration change, not a code change. Run
`integration360 validate` after editing (the test suite runs it too); it
prints one line per inconsistency and nothing when the files hold together.

| File | What it defines | Change it when |
|---|---|---|
| `pipelines.yml` | what each business date expects of each pipeline, by channel | a pipeline is added or retired, an interface moves, an SLA changes |
| `schema_registry.yml` | one contract per interface: pattern, RAW table, columns, zero-row rule | a feed is added, a provider changes a file's layout, a column is added or removed |
| `taxonomy.yml` | every error code, its class, meaning and fix | a loader, check or connector starts emitting a new code |
| `rules.yml` | thresholds, the calendar, the gate, domains, refused columns, the listener's contract | a limit is tuned, a holiday is added, a new domain or a new loader event appears |

Environment variables win over `rules.yml` for the numbers a deployment may
tune: `I360_TIMEZONE`, `I360_STALE_MINUTES`, `I360_LISTENER_STALL_MINUTES`,
`I360_GATE_SYSTEM_EVENT`. The files' locations can be moved with
`I360_PIPELINES_FILE`, `I360_SCHEMA_REGISTRY_FILE`, `I360_TAXONOMY_FILE` and
`I360_RULES_FILE`.

## A new feed arrives

1. Add a contract to `schema_registry.yml`:

   ```yaml
   - interface: FXFORWARD                      # the FILE_NAME the loader's configuration will use, upper case
     version: 1
     effective: 2027-01-15                     # the first business date delivered in this layout
     file_name_pattern: ^GWP_SS14004_Out_FxForward_(\d{8})\.out$   # exactly as FILE_SCHEMA_CONFIG will have it
     raw_table: RAW_FX_FORWARD
     allow_zero_rows: true                     # may the feed legitimately be empty on a day?
     columns: [CONTRACT_ID, ACCOUNT_ID, BUY_CURRENCY, SELL_CURRENCY, ...]   # the RAW source attributes, DDL order
   ```

   Never list `BUSINESS_DATE`, `FILE_REGISTRY_ID` or `FILE_ROW_NUMBER`; the loader stamps them.
2. Add the interface to a pipeline in `pipelines.yml`, or create one (below).
   The validator refuses a contract no pipeline expects, because an
   unexpected file is never judged.
3. Validate. Until the hub's `FILE_SCHEMA_CONFIG` carries the row, the
   service uses the contract's pattern to spot the file in landing and to
   expect it; once it does, the control schema wins.

## A provider changes a file's layout

1. Add a new contract entry for the same interface with `version` one higher,
   the new `effective` date and the new column list. Keep the old entry.
2. Validate. The drift report compares each RAW table against the current
   version from its effective date, so the day the layout changes is the day
   the report says what the RAW table is missing, before a file is
   quarantined for it.
3. Once the RAW table has been changed through change control, the drift
   clears on its own.

A column the provider removed stays in the contract until the RAW table drops
it; the report says "extra in RAW" meanwhile, which is the truth.

## A new pipeline

Add an entry to `pipelines.yml`. The fields depend on the channel:

| Field | file | event | api | outbound |
|---|---|---|---|---|
| `id` | short handle, unique | same | same | same |
| `dag_id` | the DAG id as deployed from the DAG folder; several pipelines may share one | same | same | same |
| `name`, `domain`, `sla` | required; `sla` is `HH:MM` local, the time by which the pipeline should have closed | same | same | same |
| `interfaces` | the FILE_NAMEs it loads | no | no | no |
| `staging` | the dbt staging models carrying `DQ_STATUS_CD`, if any | if any | no | no |
| `topic` | no | the event hub topic | no | no |
| `route` | no | no | the gateway route, `{id}` for a path parameter | no |
| `loader` | no | no | no | the loader type in the submission registry |

A file or outbound pipeline's deadline falls on the next calendar day
(overnight processing); an event or api pipeline's on the business date.
`domain` decides how the date closes: a domain listed under
`accounting_domains` in `rules.yml` closes only when everything promised is
loaded, nothing fails, nothing is held and nothing was rejected downstream.
Any other domain closes with held rows carried forward and visible. A domain
that is neither must be listed under `domains` in `rules.yml`, so a typo does
not quietly make an accounting pipeline non-accounting.

## A new error code

Add a row to `taxonomy.yml`:

```yaml
- code: ENCODING_INVALID          # exact code, or a prefix with * (MISSING_*)
  source: loader                  # loader | dq | dbt | monitoring | events | submission | gateway | check
  cls: reject                     # reject | hold | exception | technical
  meaning: The file is not valid UTF-8; nothing was loaded.
  fix: Provider resends in the agreed encoding.
```

The class decides where the code shows on the exceptions page and what the
page says to do. The validator refuses an unknown class or source, and
refuses a taxonomy that lacks any of the loader's thirteen codes.

## A threshold, a holiday, a new loader event

All in `rules.yml`:

- `thresholds`: minutes before a stalled partition, an open box, an unresolved
  submission or an in-flight registry row becomes a gap; how far from its
  baseline a pipeline must be to count as divergent, and how many dates make
  a baseline.
- `calendar.holidays`: dates on which nothing is expected; the estate shows
  the date as not a business day and raises no missing-file gap.
- `gate.system_event`: the provider's system event that completes the event
  arm. `EDB` is event 2, the batch-date flip.
- `sensitive_columns`: patterns for columns whose values the bad-rows sample
  must never return. Add, never remove, unless a name was a false match.
- `events.loader_events`: a loader print line `EVENT <name> ...` the listener
  should understand, and the status it implies.

## What the validator checks

Pipelines: unique ids, known channel, `HH:MM` SLA, the channel's required
field present, every interface under a contract, every interface claimed by
exactly one pipeline, every contract claimed by some pipeline, known domain.
Contracts: unique interface, columns present and unique, no loader stamp
among them, a pattern that compiles and captures the date, an effective date,
accepted values that name real columns, and no two patterns claiming the same
file name (the loader leaves such a file untouched). Taxonomy: unique codes
per source, known class and source, meaning and fix present, the loader's
thirteen codes all present. Rules: numeric thresholds, ISO holidays, day
names, compiling patterns, a known time zone, known loader-event statuses.

## What is still code

The judgement itself: how completeness, timeliness and correctness are
derived per channel, the gate's two arms, what counts as a gap. Those are the
design, and changing them is a change to the design, with a test.

## Stage 2 and target tables with their own date column

`intermediate:` and `marts:` entries are table names, optionally `OWNER.TABLE`. A table
whose date column is not the layer's default (`BUSINESS_DATE` for stage 2, `UPD_DATE`
for the target) names it after `@`: `int_bbh_entity_star@UPD_DATE`,
`int_bbh_open_trade_star@EFFECTIVE_DATE`. The counter uses that column for that table
only; everything else about the layer stays as `rules.yml` says.

## The date control row

`BBH_BUSINESS_DATE_CONTROL` is written by the ingestion DAG (`bbh_date_control.py`), one row per business date with at
least one file: `STATUS` (WAITING, BLOCKED, READY, TRIGGERED, TRANSFORMED, TRANSFORM_FAILED), the feeds expected, loaded,
missing and blocked, `READY_TS`, `TRIGGERED_TS`, `COMPLETED_TS` and `TRANSFORM_RUN_ID`, times in UTC. It is read only: shown
on each date of the Reconcile page and in the evidence, and its run id says which transformation run worked the date. It
does not change a verdict. `I360_T_DATE_CONTROL` names another table; the earlier `DATE_CONTROL` layout
(`SLA_CUTOFF_TS`, `TRIGGER_TS`, `COMPLETE_TS`, the two DAG run ids) is still understood.


## Why a date is red or amber

`engine/why.py` turns the stored verdict into one sentence per cause, worst first, each with what to do: the file and its
error code, the failed task, the failing check, the files not arrived, the rows held by reason, the rows not merged, and how
late the last file was against the cutoff in the business time zone. `GET /history` carries them as `why` on each row. It
judges nothing, and dates judged earlier explain themselves without being collected again.

## The deployed DAG and the column expressions

Two things the board shows straight from the deployed code, not from the design:

- **The DAG as Airflow runs it.** `GET /integration360/dag/{dag_id}?date=YYYYMMDD` reads the serialised DAG from Airflow's metadata
  database (the REST API's task list when only that is connected): tasks, operator types, the edges between them, each task's dbt
  selector (`--select tag:stg+`, a model name, a path) and the models that selector resolves to in the latest manifest, laid out in
  levels, with the states of the run for the date folded in (mapped tasks rolled up: failed beats running beats success). The board's
  DAG tab and CP 360's About tab and run page draw it. Nothing of the command lines or the DAG source is kept; a task's `doc_md` is
  redacted and cut to 400 characters.
- **The expression behind a column.** Each lineage edge now carries the output column's own expression from the compiled model,
  composed through CTEs (`NVL(UPPER(TRIM(s.X)), 0)` for an outer NVL over an inner UPPER/TRIM), redacted and cut to 1,000 characters.
  The trace endpoint returns it as `derivation`, step by step from the file to the column asked about, and the Lineage tab shows it
  under the focused column. The model's filters, joins and the rest of its SQL are still not stored: this is the one deliberate
  relaxation of the "no SQL text" rule, and it is per column.
