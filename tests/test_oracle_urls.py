"""One connection string, three forms: easy-connect, the SQLAlchemy URL, and a path that is a service name."""
from integration360.config import oracle_connection, Settings, reset_settings
from integration360.store.db import normalize_url


def test_a_dsn_may_be_the_whole_url_and_yields_easy_connect_plus_credentials():
    assert oracle_connection("db-host:2000/svc1", "u", "p") == ("db-host:2000/svc1", "u", "p")
    assert oracle_connection("oracle+oracledb://app:s3cret@db-host:2000/svc1") == ("db-host:2000/svc1", "app", "s3cret")
    assert oracle_connection("oracle+oracledb://app:s3cret@db-host:2000/?service_name=svc1") == ("db-host:2000/svc1", "app", "s3cret")
    assert oracle_connection("oracle://app:p%40ss@db-host/svc1") == ("db-host/svc1", "app", "p@ss")
    # a user or password given on its own wins over the one in the URL
    assert oracle_connection("oracle+oracledb://app:s3cret@db-host:2000/svc1", "reader", "") == ("db-host:2000/svc1", "reader", "s3cret")


def test_settings_read_the_url_form_for_all_three_readers(monkeypatch):
    for k in ("I360_ORACLE_USER", "I360_ORACLE_PASSWORD", "I360_STAGING_DSN", "I360_STAGING_USER", "I360_STAGING_PASSWORD", "I360_TARGET_USER", "I360_TARGET_PASSWORD"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("I360_ORACLE_DSN", "oracle+oracledb://ctl_reader:pw1@ctl-host:2000/ctl")
    monkeypatch.setenv("I360_TARGET_DSN", "oracle+oracledb://mart_reader:pw3@tgt-host:2000/?service_name=marts")
    s = Settings.from_env()
    assert (s.oracle_dsn, s.oracle_user, s.oracle_password) == ("ctl-host:2000/ctl", "ctl_reader", "pw1")
    assert (s.staging_dsn, s.staging_user, s.staging_password) == ("ctl-host:2000/ctl", "ctl_reader", "pw1")   # defaults to control
    assert (s.target_dsn, s.target_user, s.target_password) == ("tgt-host:2000/marts", "mart_reader", "pw3")
    reset_settings()


def test_store_url_path_is_a_service_name_not_a_sid():
    assert normalize_url("oracle+oracledb://app:pw@db-host:2000/svc1") == "oracle+oracledb://app:pw@db-host:2000/?service_name=svc1"
    assert normalize_url("oracle://app:pw@db-host:2000/svc1") == "oracle+oracledb://app:pw@db-host:2000/?service_name=svc1"
    assert normalize_url("oracle+oracledb://app:pw@db-host:2000/?service_name=svc1") == "oracle+oracledb://app:pw@db-host:2000/?service_name=svc1"
    assert normalize_url("oracle+oracledb://app:pw@db-host:2000/?sid=ORCL") == "oracle+oracledb://app:pw@db-host:2000/?sid=ORCL"
    assert normalize_url("sqlite:///./x.db") == "sqlite:///./x.db"


def test_admin_shows_a_url_dsn_with_its_password_masked(monkeypatch):
    from integration360.admin import current
    monkeypatch.setenv("I360_ORACLE_DSN", "oracle+oracledb://app:s3cret@db-host:2000/svc1")
    v = current()["I360_ORACLE_DSN"]
    assert "s3cret" not in v and "app:***@" in v
