"""integration360 serve | observe | pull | sources | ingest-dbt"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta, timezone


def _progress_printer(tty: bool):
    """What the collect command prints as the collection moves: on a terminal a spinner while pulling and a bar across the
    dates, redrawn in place; elsewhere (an Airflow task log, a Job) one plain line per step. Nothing from the hub is in it."""
    import time
    state = {"t0": time.monotonic(), "spin": 0, "red": 0, "verdicts": 0, "failed": 0}
    width = 28

    def line(s, end="\n"):
        sys.stdout.write(s + end)
        sys.stdout.flush()

    def bar(n, of):
        filled = int(width * n / max(of, 1))
        return "[" + "#" * filled + "." * (width - filled) + "]"

    def eta(n, of, since_t):
        if n == 0:
            return ""
        per = (time.monotonic() - since_t) / n
        left = per * (of - n)
        return f"eta {int(left // 60)}m{int(left % 60):02d}s" if left >= 60 else f"eta {int(left)}s"

    def tell(stage, info):
        if stage == "start":
            line(f"collection {info['collection_id']}: {info['dates']} business dates, runs since {info['since'][:16]}, sources: {', '.join(info['sources']) or 'none'}")
        elif stage == "pulling":
            state["spin"] += 1
            what = info["source"]
            if info.get("written") is not None:
                msg = f"  pulling {what}: writing {info['written']}/{info['fetched']} events to the store"
            elif info.get("fetched") is not None:
                msg = f"  pulling {what}: {info['fetched']} events fetched, writing them to the store"
            else:
                msg = f"  pulling {what}: reading the runs and tasks in the window"
            if tty:
                spinner = "|/-\\"[state["spin"] % 4]          # no backslash inside an f-string expression: Python 3.11 refuses it
                line("\r" + spinner + f" {msg:<76}", end="")
            elif info.get("written") is None:
                line(msg)
        elif stage == "pulled_source":
            why = f" ({info['reason']})" if not info.get("n") and info.get("reason") else ""
            if tty:
                line(f"\r  {info['source']}: {info['n']} events{why}{' ' * 50}")
            else:
                line(f"  {info['source']}: {info['n']} events{why}")
        elif stage == "pulled":
            line(f"pulled in {info.get('seconds')}s: " + ", ".join(f"{k}={v}" for k, v in info.items() if k != "seconds"))
            state["t1"] = time.monotonic()
            if tty:
                line(f"{bar(0, 1)}   0/?  observing the dates ...", end="")
            else:
                line("observing each date (a few seconds per pipeline with the hub on a VPN) ...")
        elif stage in ("observed", "failed"):
            n, of = info["n"], info["of"]
            if stage == "observed":
                state["red"] += info["red"]; state["verdicts"] += info["verdicts"]
            else:
                state["failed"] += 1
            tail = (f"{info['date']} verdicts={info['verdicts']} red={info['red']} gaps={info['gaps']} {info['seconds']}s" if stage == "observed"
                    else f"{info['date']} FAILED {info['error'][:60]} {info['seconds']}s")
            if tty:
                line(f"\r{bar(n, of)} {n:3}/{of}  {tail:<70} {eta(n, of, state.get('t1', state['t0']))}", end="\n" if n == of else "")
            else:
                line(f"  {n:3}/{of}  {tail}")
            if n == of:
                line(f"done: {state['verdicts']} verdicts, {state['red']} red, {state['failed']} dates failed, {int(time.monotonic() - state['t0'])}s in all")

    return tell


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="integration360", description="Integration 360: observability for the CP Integration Hub")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sv = sub.add_parser("serve", help="run the API and the scheduled observation")
    sv.add_argument("--host", default="0.0.0.0"); sv.add_argument("--port", type=int, default=8080)
    ob = sub.add_parser("observe", help="run one observation cycle and print the verdicts")
    ob.add_argument("--date", help="YYYY-MM-DD (default: today and yesterday)"); ob.add_argument("--back", type=int, default=1); ob.add_argument("--no-alerts", action="store_true")
    pl = sub.add_parser("pull", help="pull Airflow runs and dbt artifacts since N minutes ago")
    pl.add_argument("--since-minutes", type=int, default=30)
    co = sub.add_parser("collect", help="run one collection (pull, then observe the dates) and write the ledger row; the initial load from a laptop or a Job")
    co.add_argument("--dates", default="", help="comma-separated YYYY-MM-DD; default today and yesterday")
    co.add_argument("--since-days", type=int, default=0, help="observe this many business days back instead of --dates")
    co.add_argument("--verbose", action="store_true", help="log every reader's queries and warnings to stderr")
    co.add_argument("--no-bar", action="store_true", help="print one line per date instead of a progress bar (the default when not on a terminal)")
    co.add_argument("--mode", default="manual", help="initial | scheduled | manual")
    sub.add_parser("sources", help="which sources are connected")
    sub.add_parser("validate", help="check pipelines.yml, schema_registry.yml, taxonomy.yml and rules.yml against each other")
    sub.add_parser("purge", help="apply the retention rules now and report what was deleted")
    rp = sub.add_parser("replay", help="read an event archive folder in full (every file, dedupe on the stable id) and re-derive runs, tasks and tests")
    rp.add_argument("--from", dest="folder", required=True, help="the folder the collector's file sink writes to")
    dd = sub.add_parser("ddl", help="print the store's CREATE statements for a DBA to review (the service can also create them itself on first start)")
    dd.add_argument("--dialect", default="oracle", choices=["oracle", "sqlite", "postgresql"])
    sub.add_parser("init-store", help="create the store's tables in I360_STORE_URL now (idempotent)")
    ad = sub.add_parser("admin", help="enter and test each connector's address, user id and password; writes the secrets file")
    ad.add_argument("action", nargs="?", default="setup", choices=["setup", "test", "show"], help="setup (prompt), test (check all), show (masked values)")
    ad.add_argument("--only", default="", help="comma-separated connector keys, e.g. oracle,airflow")
    ad.add_argument("--file", default=None, help="the secrets file to write (default .env, or I360_SECRETS_FILE)")
    dp = sub.add_parser("ingest-dbt", help="post a dbt target folder into the store directly")
    dp.add_argument("--target", required=True); dp.add_argument("--dag", required=True); dp.add_argument("--business-date", default=None)
    a = ap.parse_args(argv)

    if a.cmd == "admin":
        from . import admin as adm
        from pathlib import Path
        path = Path(a.file) if a.file else adm.secrets_file()
        adm.load_env_file(path)
        from .config import reset_settings
        reset_settings()
        only = {k.strip() for k in a.only.split(",") if k.strip()}
        conns = [c for c in adm.CONNECTORS if not only or c["key"] in only]
        if a.action == "show":
            for c in conns:
                print(f"[{c['key']}] {c['title']}")
                for f in c["fields"]:
                    v = adm.current()[f["env"]]
                    print(f"    {f['env']:28} {v or '(empty)'}")
            return 0
        if a.action == "test":
            worst = 0
            for c in conns:
                r = adm.check(c["key"])
                print(f"{r['state']:7} {c['key']:9} {r['detail']}")
                worst = max(worst, 1 if r["state"] == "failed" else 0)
            return worst
        import getpass
        print(f"Integration 360 connectors. Values go to {path} (owner read/write only, ignored by git). Enter to keep, '-' to clear, "
              f"Ctrl+C to stop (what you have entered so far is kept).", file=sys.stderr)
        for c in conns:
            print(f"\n[{c['key']}] {c['title']}\n    {c['why']}", file=sys.stderr)
            values, skip = {}, set()
            try:
                for f in c["fields"]:
                    if f["env"] in skip:
                        continue
                    have = adm.current()[f["env"]]
                    shown = "(set)" if (f["secret"] and have) else (have or "(empty)")
                    prompt = f"    {f['label']} [{shown}]: "
                    try:
                        v = getpass.getpass(prompt) if f["secret"] else input(prompt)
                    except EOFError:        # end of input: keep the rest as it is
                        break
                    if v == "":
                        continue
                    values[f["env"]] = "" if v == "-" else v
                    # a DSN given as a URL with user:password@ already answers the next two prompts
                    if f["env"].endswith("_DSN") and "://" in v and "@" in v:
                        base = f["env"][: -len("_DSN")]
                        skip.update({base + "_USER", base + "_PASSWORD"})
                        print("    (user id and password taken from the URL; the password is masked wherever it is shown)", file=sys.stderr)
            except KeyboardInterrupt:
                if values:
                    adm.apply(values, persist=True, path=path)
                print(f"\nstopped; {len(values)} value(s) of [{c['key']}] kept in {path}", file=sys.stderr)
                return 130
            if values:
                adm.apply(values, persist=True, path=path)
            r = adm.check(c["key"])
            print(f"    -> {r['state']}: {r['detail']}", file=sys.stderr)
        print(f"\nwritten to {path}; start the service with `integration360 serve` or restart the pod", file=sys.stderr)
        return 0

    if a.cmd == "ddl":
        from sqlalchemy.dialects import oracle, postgresql, sqlite
        from sqlalchemy.schema import CreateIndex, CreateTable
        from .store.schema import metadata
        d = {"oracle": oracle, "sqlite": sqlite, "postgresql": postgresql}[a.dialect].dialect()
        print(f"-- Integration 360 store, {a.dialect}: the service's own tables. Run as the store owner; the service also creates them itself on first start.")
        for t in metadata.sorted_tables:
            print(str(CreateTable(t).compile(dialect=d)).strip() + ";")
            for ix in t.indexes:
                print(str(CreateIndex(ix).compile(dialect=d)).strip() + ";")
        return 0
    if a.cmd == "init-store":
        from .config import settings
        from .store import db
        from .store.schema import metadata
        db.engine()
        print(f"store {settings().store_url.split('://')[0]}: {len(metadata.sorted_tables)} table(s) present or created: " + ", ".join(t.name for t in metadata.sorted_tables))
        return 0
    if a.cmd == "purge":
        from .store import db
        from .store.retention import purge
        db.engine()
        print(json.dumps(purge(), indent=1, default=str))
        return 0
    if a.cmd == "replay":
        from .adapters import ArchiveReader
        from .ingest import ingest_events
        from .store import db
        db.engine()
        rdr = ArchiveReader(a.folder)
        if not rdr.available:
            print("folder not found:", a.folder, file=sys.stderr)
            return 2
        lines = rdr.lines(None)
        res = ingest_events(lines, source="archive")
        print(json.dumps({"files": len(rdr.files()), "lines": len(lines), **res}))
        return 0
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
    if a.cmd == "collect":
        from datetime import datetime, timedelta, timezone
        from .engine.collect import collect
        from .engine.observe import business_dates
        import logging
        logging.basicConfig(level=logging.INFO if a.verbose else logging.WARNING, format="%(levelname)s %(name)s: %(message)s", stream=sys.stderr)
        now = datetime.now(timezone.utc)
        dates = [d.strip() for d in a.dates.split(",") if d.strip()] or business_dates(now.date(), back=max(a.since_days, 1) if a.since_days else 1)

        tell = _progress_printer(tty=sys.stdout.isatty() and not a.no_bar)

        res = collect(src, dates, now - timedelta(days=(a.since_days or 2) + 1), mode=a.mode, requested_by="cli", now=now, progress=tell)
        print(f"{res['status']:9} {res['collection_id']}  dates={len(dates)}  verdicts={res.get('verdicts') or 0}  gaps={res.get('gaps') or 0}" + (f"  error={res.get('error')}" if res.get("error") else ""))
        return 0 if res["status"] == "succeeded" else 1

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
