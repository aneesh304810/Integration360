"""No host, owner, credential or client value anywhere in the repository or in what the service returns."""
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FORBIDDEN = re.compile(r"testbbh|apps\.ocp|CPACC|PBDWHDBT|:2483|\.internal\b|billing-sftp|@bbh\.com|tools\.bbh|password[ \t]*=[ \t]*['\"]?(?!self\b)[A-Za-z0-9]{4,}", re.I)
ALLOW = {"tests/conftest.py", "tests/test_adapters.py", "tests/test_security.py", "tests/test_ingest.py", "tests/test_listener.py"}   # the synthetic secrets the redactor must remove


def _tracked():
    out = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True).stdout.split()
    return out or [str(p.relative_to(ROOT)) for p in ROOT.rglob("*") if p.is_file() and ".venv" not in p.parts and ".git" not in p.parts]


def test_no_forbidden_values_in_sources():
    bad = []
    for rel in _tracked():
        if rel in ALLOW or rel.endswith((".png", ".db", ".pyc")) or "__pycache__" in rel or rel.startswith(".venv"):
            continue
        p = ROOT / rel
        if not p.exists():
            continue
        txt = p.read_text(errors="ignore")
        for m in FORBIDDEN.finditer(txt):
            bad.append(f"{rel}: {m.group(0)}")
    assert not bad, bad


def test_env_example_has_no_values():
    """Every value in the example is empty or a plain default: a table name, a number, a zone, a config path. Nothing that could be a secret or a host."""
    ok = re.compile(r"^(|sqlite:///\./integration360\.db|[A-Z][A-Z0-9_]*|\d+|America/New_York|config/[a-z_]+\.yml|/data/landing)$")
    for line in (ROOT / ".env.example").read_text().splitlines():
        if "=" in line and not line.strip().startswith("#"):
            k, _, v = line.partition("=")
            assert ok.match(v.split("#")[0].strip()), line


def test_gitignore_covers_secrets_and_local_state():
    g = (ROOT / ".gitignore").read_text()
    for must in (".env", "*.db", ".venv"):
        assert must in g
