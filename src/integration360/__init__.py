"""Integration 360: end-to-end observability, monitoring and error troubleshooting
for the CP Integration Hub.

Reads Airflow, dbt, the hub's Oracle control schema, the schema registry and the
CP API gateway, across every inbound and outbound feed, and answers three
questions per pipeline and business date: is it complete, is it on time, is it
correct. Owns derived state only: verdicts, rollups, alerts and notes. The hub
owns quarantine, replay and the registry; this service never writes to them.
"""

__version__ = "0.1.0"
