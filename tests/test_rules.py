"""The rule files are the product's definitions; they must hold together, and the engine must read them."""
from datetime import date

from conftest import BD


def test_shipped_rules_validate(env):
    from integration360.rules import validate
    assert validate(env) == []


def test_validator_catches_the_common_mistakes(env, tmp_path, monkeypatch):
    from integration360.config import reset_settings, settings
    from integration360.rules import validate
    (tmp_path / "pipelines.yml").write_text("""
pipelines:
  - {id: a, dag_id: d1, name: A, channel: file, domain: Accounting, interfaces: [EOD_POSITIONS, NOT_A_FEED], sla: "6:30"}
  - {id: a, dag_id: d2, name: B, channel: event, domain: Accounting, sla: "18:00"}
  - {id: c, dag_id: d3, name: C, channel: file, domain: Accounting, interfaces: [EOD_POSITIONS], sla: "06:30"}
  - {id: e, dag_id: d4, name: E, channel: outbound, domain: Mystery, sla: "09:00"}
""")
    (tmp_path / "taxonomy.yml").write_text("""
codes:
  - {code: FILE_EMPTY, source: loader, cls: nonsense, meaning: m, fix: f}
""")
    (tmp_path / "rules.yml").write_text("""
timezone: Mars/Olympus
thresholds: {box_open_minutes: -5}
calendar: {holidays: [tomorrow], weekend: [SAT, SUN, FUNDAY]}
sensitive_columns: ["("]
events: {loader_events: {files_loaded: happy}}
""")
    monkeypatch.setenv("I360_PIPELINES_FILE", str(tmp_path / "pipelines.yml"))
    monkeypatch.setenv("I360_TAXONOMY_FILE", str(tmp_path / "taxonomy.yml"))
    monkeypatch.setenv("I360_RULES_FILE", str(tmp_path / "rules.yml"))
    monkeypatch.delenv("I360_TIMEZONE", raising=False)
    reset_settings()
    problems = validate(settings())
    text = "\n".join(problems)
    for must in ("duplicate pipeline id", "sla must be HH:MM", "needs a topic", "needs a loader", "NOT_A_FEED has no contract",
                 "claimed by more than one pipeline", "no pipeline expects this interface", "cls must be one of", "has no row",
                 "must be a number >= 0", "is not an ISO date", "FUNDAY", "does not compile", "domain 'Mystery'", "status must be", "not a known zone"):
        assert must in text, must
    reset_settings()


def test_rules_feed_the_engine(env, monkeypatch, tmp_path):
    from integration360.config import reset_settings, settings
    from integration360.engine.expectations import expected_today, is_business_day
    s = settings()
    assert s.thresholds["box_open_minutes"] == 60 and s.thresholds["submission_age_minutes"] == 240 and s.gate_system_event == "EDB"
    assert is_business_day(date(2026, 12, 16), s) and not is_business_day(date(2026, 12, 25), s) and not is_business_day(date(2026, 12, 20), s)
    assert expected_today(s, "2026-12-25") == []
    assert next(p for p in s.pipelines if p.id == "file-pos").accounting and not next(p for p in s.pipelines if p.id == "file-acct").accounting
    # a tightened rule changes the judgement without a code change
    (tmp_path / "rules.yml").write_text("thresholds: {box_open_minutes: 5000, submission_age_minutes: 5000}\ngate: {system_event: PRICING}\n")
    monkeypatch.setenv("I360_RULES_FILE", str(tmp_path / "rules.yml"))
    reset_settings()
    s2 = settings()
    assert s2.thresholds["box_open_minutes"] == 5000 and s2.gate_system_event == "PRICING"
    reset_settings()


def test_taxonomy_and_refused_columns_come_from_files(env):
    from integration360.adapters import classify, taxonomy
    from integration360.adapters.hub_reader import sensitive
    assert len(taxonomy()) == 31 and classify("ZERO_ROWS_NOT_ALLOWED", "loader")["cls"] == "reject"
    assert sensitive().search("NATIONAL_INSURANCE_NUMBER") and not sensitive().search("ACCOUNT_BASE_CURRENCY")
