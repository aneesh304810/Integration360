"""integration360 serve | observe | pull | sources | ingest-dbt"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta, timezone


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="integration360", description="Integration 360: observability for the CP Integration Hub")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sv = sub.add_parser("serve", help="run the API and the scheduled observation")
    sv.add_argument("--host", default="0.0.0.0"); sv.add_argument("--port", type=int, default=8080)
    ob = sub.add_parser("observe", help="run one observation cycle and print the verdicts")
    ob.add_argument("--date", help="YYYY-MM-DD (default: today and yesterday)"); ob.add_argument("--back", type=int, default=1); ob.add_argument("--no-alerts", action="store_true")
    pl = sub.add_parser("pull", help="pull Airflow runs and dbt artifacts since N minutes ago")
    pl.add_argument("--since-minutes", type=int, default=30)
    sub.add_parser("sources", help="which sources are connected")
    sub.add_parser("validate", help="check pipelines.yml, schema_registry.yml, taxonomy.yml and rules.yml against each other")
    dp = sub.add_parser("ingest-dbt", help="post a dbt target folder into the store directly")
    dp.add_argument("--target", required=True); dp.add_argument("--dag", required=True); dp.add_argument("--business-date", default=None)
    a = ap.parse_args(argv)

    if a.cmd == "validate":
        from .config import settings
        from .rules import validate
        problems = validate(settings())
        for p in problems:
            print("PROBLEM", p)
        print(f"{len(problems)} problem(s)" if problems else "rules hold together", file=sys.stderr)
        return 1 if problems else 0

    from .adapters import build
    from .config import settings
    from .store import db
    db.engine()
    src = build(settings())

    if a.cmd == "serve":
        import uvicorn
        uvicorn.run("integration360.app:app", host=a.host, port=a.port, log_level="info")
        return 0
    if a.cmd == "observe":
        from .engine.observe import business_dates, observe
        dates = [a.date] if a.date else business_dates(back=a.back)
        res = observe(src, dates, raise_alerts=not a.no_alerts)
        for v in res["verdicts"]:
            print(f"{v['business_date']} {v['status']:5} {v['pipeline_id']:12} complete={v['completeness']:8} timely={v['timeliness']:8} correct={v['correctness']:8} {v['reason']}")
        print(json.dumps({"gaps": res["gaps"], "divergences": res["divergences"], "drifts": res["drifts"], "alerts_raised": len(res["alerts_raised"])}, default=str, indent=1))
        return 0
    if a.cmd == "pull":
        from .engine.observe import pull
        print(json.dumps(pull(src, datetime.now(timezone.utc) - timedelta(minutes=a.since_minutes))))
        return 0
    if a.cmd == "sources":
        print(json.dumps(src.status(), indent=1))
        return 0
    if a.cmd == "ingest-dbt":
        from .adapters.dbt_results_reader import DbtResultsReader
        from .ingest import ingest_dbt
        import os
        rdr = DbtResultsReader(os.path.dirname(a.target.rstrip("/")) or ".", a.dag)
        n = 0
        for p in rdr.pull():
            p["dag_id"] = a.dag
            if a.business_date:
                p["business_date"] = a.business_date
            print(json.dumps(ingest_dbt(p))); n += 1
        print(f"{n} run(s) ingested", file=sys.stderr)
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
