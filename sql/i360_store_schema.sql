-- Integration 360's store: CP 360's database (Integration 360 is part of CP 360; the CP 360
-- application user is the store owner and the i360_* tables CP 360 created are reused), or a
-- schema of its own when the store is kept apart. The service keeps what it
-- derives there: runs, tasks, tests, events, verdicts, rollups, alerts, notes, lineage.
-- The tables are the service's own (SQLAlchemy); either let the service create them on
-- first start, or review the DDL first with `integration360 ddl --dialect oracle` and run it
-- as the store owner. This script is the grants. Placeholders in angle brackets; no host,
-- password or client value belongs here.
--
-- Two connections, two jobs, which may be one user or two:
--   the store owner   owns the i360_* / int360_* tables; I360_STORE_URL connects as it
--   the source reader read-only on the hub's control schema and staging views; I360_ORACLE_USER connects as it
-- When staging (stage 2) or the marts (stage 3) sit on another database, the same SELECT grants are made there,
-- to the users I360_STAGING_USER and I360_TARGET_USER; the service opens one connection per database and never
-- joins across them.

-- ---- the store owner needs to create its own tables, nothing beyond its schema
GRANT CREATE SESSION, CREATE TABLE, CREATE SEQUENCE TO <i360_store_owner>;
ALTER USER <i360_store_owner> QUOTA 2G ON <tablespace>;

-- ---- the source reader: SELECT only, on exactly what the service reads
GRANT CREATE SESSION TO <i360_reader>;
-- the loader's control tables
GRANT SELECT ON <control_owner>.FILE_SCHEMA_CONFIG TO <i360_reader>;
GRANT SELECT ON <control_owner>.FILE_REGISTRY      TO <i360_reader>;
-- the hub's registries for the event, outbound and API channels and the gate (see sql/i360_expected_sources.sql)
GRANT SELECT ON <control_owner>.MICRO_BATCH        TO <i360_reader>;
GRANT SELECT ON <control_owner>.EVENT_OFFSET       TO <i360_reader>;
GRANT SELECT ON <control_owner>.SYSTEM_EVENT       TO <i360_reader>;
GRANT SELECT ON <control_owner>.SUBMISSION         TO <i360_reader>;
GRANT SELECT ON <control_owner>.SUBMISSION_STATUS  TO <i360_reader>;
GRANT SELECT ON <control_owner>.GATEWAY_LOG        TO <i360_reader>;
GRANT SELECT ON <control_owner>.SCHEMA_REGISTRY    TO <i360_reader>;
GRANT SELECT ON <control_owner>.BBH_BUSINESS_DATE_CONTROL       TO <i360_reader>;
-- the staging models the service counts held rows in (DQ_STATUS_CD, DQ_FAIL_REASON_CDS) and the RAW tables the bad-rows
-- sample joins to: one grant per model and table named in config/pipelines.yml, for example
GRANT SELECT ON <staging_owner>.STG_ACCOUNT        TO <i360_reader>;
GRANT SELECT ON <staging_owner>.STG_EOD_POSITIONS  TO <i360_reader>;
GRANT SELECT ON <control_owner>.RAW_ACCOUNTS       TO <i360_reader>;
GRANT SELECT ON <control_owner>.RAW_EOD_POSITIONS  TO <i360_reader>;
-- the marts the service counts per business date (stage 3, on the target database): one grant per table in pipelines.yml `marts:`
-- GRANT SELECT ON <mart_owner>.<MART_TABLE>        TO <i360_target_reader>;

-- ---- what the store holds (sizes for the DBA)
-- i360_event              one row per structured event from the task pods     a few thousand a day; kept retention.events_days (90)
-- i360_run / i360_task    one row per DAG run and task try                      hundreds a day; kept retention.runs_days (400)
-- i360_test               one row per dbt node or check per run                 hundreds a day; kept retention.tests_days (400)
-- int360_verdict_snapshot one row per pipeline and business date                about 20 a day; kept retention.verdicts_days (400)
-- int360_rollup_daily     one row per channel and business date                 4 a day
-- int360_alert_log        one row per alert raised                              small
-- i360_note               what people write against a finding                   kept forever by default
-- i360_lineage_*          one row per column and per column edge per manifest   about 2,000 columns and 3,000 edges per manifest version
