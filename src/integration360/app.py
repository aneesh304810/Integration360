"""The service. `create_app()` wires settings, the store, the sources and the
scheduler; the API lives under /integration360; the root serves a small
server-rendered estate page so the service is usable on its own, and the CP 360
Run console can point at the same endpoints."""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from html import escape

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse

from . import __version__
from .adapters import Sources, build
from .api import api, hec
from .api.estate_router import estate
from .config import Settings, settings
from .engine.scheduler import Scheduler
from .store import db

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def create_app(sources: Sources | None = None, s: Settings | None = None, start_scheduler: bool = True) -> FastAPI:
    if s is None and sources is None:
        from .admin import load_env_file
        from .config import reset_settings
        if load_env_file():
            reset_settings()
    s = s or settings()
    db.engine()
    src = sources or build(s)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        sch = Scheduler(src)
        app.state.scheduler = sch
        if start_scheduler:
            sch.start()
        yield
        sch.stop()

    app = FastAPI(title="Integration 360", version=__version__, lifespan=lifespan,
                  description="End-to-end observability, monitoring and error troubleshooting for the CP Integration Hub.")
    app.state.settings = s
    app.state.sources = src
    app.state.scheduler = None
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET", "POST"], allow_headers=["*"])
    app.include_router(api)
    app.include_router(hec)

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def home(request: Request, date: str | None = None):
        return HTMLResponse(_page(estate(request, date)))

    return app


_COLOUR = {"red": "#cc3344", "amber": "#e0a13d", "green": "#0e8f7e", "none": "#9fb0c3"}


def _page(e: dict) -> str:
    rows = "".join(
        f"<tr><td>{escape(p['name'])}</td><td>{escape(p['channel'])}</td><td>{escape(p['domain'])}</td>"
        f"<td><span class=dot style='background:{_COLOUR.get(p['status'], '#999')}'></span>{escape(p['status'])}</td>"
        f"<td>{escape(str(p.get('completeness')))}</td><td>{escape(str(p.get('timeliness')))}</td><td>{escape(str(p.get('correctness')))}</td>"
        f"<td>{escape(str(p.get('closed')))}</td><td class=r>{escape(str(p.get('reason') or ''))}</td></tr>" for p in e["pipelines"])
    cells = "".join(
        f"<div class=cell><b>{escape(ch)}</b><span>{c['pipelines']} pipelines</span>"
        + "".join(f"<em style='color:{_COLOUR.get(c[q]['status'], '#999')}'>{q}: {c[q]['status']}</em>" for q in ("completeness", "timeliness", "correctness")) + "</div>"
        for ch, c in e["cells"].items())
    srcs = "".join(f"<li class='{'ok' if v['available'] else 'off'}'>{escape(k)}{(': ' + escape(v['reason'])) if v.get('reason') else ''}</li>" for k, v in e["sources"].items())
    return f"""<!doctype html><html lang=en><head><meta charset=utf-8><title>Integration 360</title>
<style>body{{font-family:Inter,system-ui,sans-serif;margin:0;padding:24px;background:#f4f6f9;color:#10193b}}h1{{font-size:20px;margin:0 0 4px}}.sub{{color:#5c7c94;font-size:13px;margin-bottom:16px}}
.cells{{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin-bottom:18px}}.cell{{background:#fff;border:1px solid #d6dde6;border-radius:10px;padding:12px 14px;display:grid;gap:4px;font-size:12px}}
.cell b{{font-size:13px;text-transform:capitalize}}.cell span{{color:#5c7c94}}table{{width:100%;border-collapse:collapse;background:#fff;border:1px solid #d6dde6;border-radius:10px;font-size:12.5px}}
th,td{{text-align:left;padding:8px 10px;border-bottom:1px solid #e6ebf2;vertical-align:top}}th{{font-size:10.5px;letter-spacing:.5px;text-transform:uppercase;color:#5c7c94}}td.r{{color:#5c7c94}}
.dot{{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px}}ul{{font-size:12px;color:#5c7c94;columns:2}}li.ok{{color:#0e8f7e}}li.off{{color:#b8800f}}</style></head><body>
<h1>Integration 360 · {escape(e['business_date'])}</h1><div class=sub>{'date open: ' + escape(', '.join(e['outstanding'])) if e['date_open'] else 'accounting date closed'} · {e['alerts_open']} open alert(s) · <a href="/docs">API</a></div>
<div class=cells>{cells}</div>
<table><thead><tr><th>Pipeline</th><th>Channel</th><th>Domain</th><th>Status</th><th>Complete</th><th>On time</th><th>Correct</th><th>Date</th><th>Why</th></tr></thead><tbody>{rows}</tbody></table>
<h3 style="font-size:13px;margin-top:18px">Sources</h3><ul>{srcs}</ul></body></html>"""


app = create_app()
