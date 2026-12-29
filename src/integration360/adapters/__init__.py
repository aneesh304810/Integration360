"""The source adapters (the ADP plane). Each reads one source and nothing else;
no SQL join spans two of them. `build()` wires the real ones from settings;
tests build them around fakes."""
from __future__ import annotations

from ..config import Settings, settings
from .airflow_db_reader import AirflowDbReader
from .archive_reader import ArchiveReader
from .airflow_reader import AirflowReader
from .dbt_results_reader import DbtResultsReader
from .error_reader import classify, taxonomy
from .event_reader import EventReader
from .gateway_reader import GatewayReader, stats as gateway_stats
from .hub_reader import HubReader
from .inbox_reader import InboxReader
from .landing_trailer_reader import LandingTrailerReader
from .loader_status_reader import LoaderStatusReader
from .oracle import FakeSource, OracleSource, Source, default_source, staging_source, target_source
from .datapoint_reader import DatapointError, DatapointReader
from .oracle_control_reader import OracleControlReader
from .splunk_reader import SplunkReader
from .target_reader import TargetReader
from .schema_registry_reader import SchemaRegistryReader, configs_from_contracts, drift, unknown_codes

__all__ = ["AirflowDbReader", "AirflowReader", "ArchiveReader", "DbtResultsReader", "EventReader", "GatewayReader", "HubReader", "InboxReader", "LandingTrailerReader", "LoaderStatusReader",
           "OracleControlReader", "SchemaRegistryReader", "FakeSource", "OracleSource", "Source", "Sources", "build", "classify", "taxonomy", "drift",
           "unknown_codes", "gateway_stats", "configs_from_contracts", "SplunkReader", "TargetReader"]


class Sources:
    """Every adapter the engine and the API use, built once."""

    def __init__(self, source: Source, s: Settings | None = None, airflow: AirflowReader | None = None, dbt: DbtResultsReader | None = None,
                 gateway: GatewayReader | None = None, registry: SchemaRegistryReader | None = None, landing: LandingTrailerReader | None = None,
                 splunk: SplunkReader | None = None, staging: Source | None = None, target: Source | None = None):
        s = s or settings()
        import os
        self.control = OracleControlReader(source)
        self.staging_source = staging or source
        self.hub = HubReader(source, s.oracle_schema, s.staging_schema, s.raw_schema, staging_source=self.staging_source)
        tr = s.rules.get("target") or {}
        # stage 3: current-state tables and views keyed by UPD_DATE / UPD_USER, no business date: rows updated on or after the date
        self.target = TargetReader(target, s.target_schema, str(tr.get("date_column") or "UPD_DATE"), mode=str(tr.get("date_mode") or "on_or_after"),
                                   writer_column=str(tr.get("writer_column") or ""), writer=s.target_writer)
        ir = s.rules.get("intermediate") or {}
        # stage 2's INT_* tables: incremental merge, one BUSINESS_DATE per row, no DQ columns; counted over the staging connection
        self.intermediate = TargetReader(self.staging_source, s.staging_schema, str(ir.get("date_column") or "BUSINESS_DATE"), setting="I360_STAGING_DSN",
                                         mode=str(ir.get("date_mode") or "equals"))
        self.loaders = LoaderStatusReader(source)
        self.events = EventReader(source)
        self.gateway = gateway or GatewayReader(source, s.gateway_url, s.gateway_token)
        self.registry = registry or SchemaRegistryReader(source if not s.schema_registry_file else None, s.schema_registry_file)
        rest = AirflowReader(s.airflow_url, s.airflow_user, s.airflow_password, s.airflow_token)
        # the metadata database wins for runs and tasks when configured; the REST reader still supplies the error line of a failed task
        self.airflow = airflow or (AirflowDbReader(s.airflow_db_url, rest=rest if rest.available else None) if s.airflow_db_url else rest)
        self.dbt = dbt or DbtResultsReader(s.dbt_artifacts)
        self.landing = landing or LandingTrailerReader(os.environ.get("I360_LANDING_FOLDER", "").strip())
        self.inbox = InboxReader()
        self.datapoint = DatapointReader(source, self.staging_source, s.raw_schema, s.staging_schema, s.oracle_schema, s.datasets,
                                         restricted=s.restricted_columns, registry_table=str(s.tables.get("file_registry") or "FILE_REGISTRY"),
                                         to_utc=s.registry_to_utc)
        self.archive = ArchiveReader(s.event_archive)
        self.splunk = splunk or SplunkReader(s.splunk_url, s.splunk_token, s.splunk_index, s.splunk_sourcetypes, s.splunk_search)
        self.source = source

    def dag_structure(self, dag_id: str) -> dict | None:
        """The deployed DAG's shape: the metadata database's serialised DAG first, the REST API second."""
        for rdr in (self.airflow, getattr(self.airflow, "rest", None)):
            if rdr is not None and getattr(rdr, "available", False) and hasattr(rdr, "structure"):
                st = rdr.structure(dag_id)
                if st:
                    return st
        return None

    def status(self) -> dict:
        """Which sources are connected, for /health and the estate board."""
        return {
            "oracle_control": {"available": self.control.available, "reason": getattr(self.source, "reason", "")},
            "datapoint": {"available": self.datapoint.available, "reason": self.datapoint.reason, "via": f"{len(self.datapoint.datasets)} dataset(s); values read live, never kept"},
            "hub_exceptions": {"available": self.hub.available, "reason": getattr(self.staging_source, "reason", ""),
                               "via": "the control connection" if self.hub.same_connection else "its own staging connection; bad rows joined in memory"},
            "target": {"available": self.target.available, "reason": self.target.reason},
            "loader_status": {"available": self.loaders.available, "reason": getattr(self.source, "reason", "")},
            "events": {"available": self.events.available, "reason": getattr(self.source, "reason", "")},
            "gateway": {"available": self.gateway.available, "reason": self.gateway.reason},
            "schema_registry": {"available": self.registry.available, "reason": self.registry.reason},
            "airflow": {"available": self.airflow.available, "reason": self.airflow.reason or ("" if self.airflow.available else "neither AIRFLOW_DB_URL nor AIRFLOW_API_URL set: push mode and the listener only"),
                        "via": "metadata database" if isinstance(self.airflow, AirflowDbReader) else "REST API"},
            "dbt_artifacts": {"available": self.dbt.available, "reason": self.dbt.reason or ("" if self.dbt.available else "I360_DBT_ARTIFACTS not set: push mode only")},
            "landing": {"available": self.landing.available, "reason": "" if self.landing.available else "I360_LANDING_FOLDER not mounted"},
            "inbox": {"available": False, "reason": self.inbox.reason},
            "archive": {"available": self.archive.available, "reason": self.archive.reason or ("" if self.archive.available else "I360_EVENT_ARCHIVE not set: no file archive to backfill from")},
            "splunk": {"available": self.splunk.available, "reason": self.splunk.reason or ("" if self.splunk.available else "SPLUNK_URL and SPLUNK_INDEX not set: the listener takes the stream from the forwarder instead")},
        }


def build(s: Settings | None = None) -> Sources:
    control = default_source()
    return Sources(control, s, staging=staging_source(control), target=target_source())
