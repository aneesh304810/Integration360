"""Post the dbt manifest to Integration 360 from the CI build, so column lineage
follows the deployed code version rather than a run. The pods are ephemeral
and their artifacts go to the log stream, which carries run results but not
the manifest; the image build is where `dbt compile` runs and manifest.json
exists. Run this as the step after it, in the pipeline that builds the dbt
image:

    python integration/ci/post_manifest.py --target dbt_project/target --dag swp_transformation

Configuration: I360_API_URL, and I360_WEBHOOK_SECRET or I360_INGEST_TOKEN.
The manifest's compiled SQL is parsed by the service and dropped; nothing of
it is stored. No credential or host of the build is sent.
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import sys
import urllib.request


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", default="target")
    ap.add_argument("--dag", default="dbt")
    ap.add_argument("--api", default=os.environ.get("I360_API_URL", ""))
    a = ap.parse_args(argv)

    def load(name):
        p = os.path.join(a.target, name)
        if not os.path.exists(p):
            return None
        with open(p, encoding="utf-8") as fh:
            return json.load(fh)
    man = load("manifest.json")
    if not man:
        print("no manifest.json in", a.target, "(run dbt compile or dbt docs generate first)", file=sys.stderr)
        return 2
    body = json.dumps({"dag_id": a.dag, "manifest": man, "catalog": load("catalog.json")}, default=str).encode()
    if not a.api:
        print("I360_API_URL not set; would post a manifest with", len(man.get("nodes") or {}), "nodes", file=sys.stderr)
        return 0
    headers = {"Content-Type": "application/json", "User-Agent": "integration360-ci/1.0"}
    secret, token = os.environ.get("I360_WEBHOOK_SECRET", ""), os.environ.get("I360_INGEST_TOKEN", "")
    if secret:
        headers["X-I360-Signature"] = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    elif token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(a.api.rstrip("/") + "/integration360/ingest/manifest", data=body, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=120) as r:  # noqa: S310
        print(r.status, r.read()[:300].decode("utf-8", "replace"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
