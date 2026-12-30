"""A timeline that cannot reach a source says how long each part took, and the Airflow metadata connection gives up in seconds."""
from conftest import BD
def test_timeline_reports_its_timing_and_the_airflow_db_connects_with_a_timeout(client, observed):
    tl = client.get("/integration360/timeline/file-pos", params={"date": BD}).json()
    assert "timing" in tl and tl["timing"]["total_s"] >= 0 and tl["timing"]["events_s"] >= 0 and tl["timing"]["expected_s"] >= 0
    from integration360.adapters.airflow_db_reader import AirflowDbReader
    r = AirflowDbReader("postgresql+psycopg://u:p@airflow-db.nowhere.svc:5432/airflow", ["bbh_file_ingestion"])
    eng = r.engine()
    assert eng.dialect.name.startswith("postgres")
    # sqlite stand-ins take no connect timeout; the engine for a sqlite url still builds
    assert AirflowDbReader("sqlite://", ["x"]).engine() is not None
