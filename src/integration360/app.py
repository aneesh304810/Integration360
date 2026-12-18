"""The service. `create_app()` wires settings, the store, the sources and the
scheduler; the API lives under /integration360; the root serves a small
server-rendered estate page so the service is usable on its own, and the CP 360
Run console can point at the same endpoints."""
from __future__ import annotations

import json
from pathlib import Path

import logging
from contextlib import asynccontextmanager
from html import escape

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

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
    app.mount("/static", StaticFiles(directory=str(Path(__file__).parent / "static")), name="static")

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def home(request: Request, date: str | None = None):
        return HTMLResponse(_page(estate(request, date)))

    return app


def _page(e: dict) -> str:
    """The board: the CP 360 console's layout, drawn by static/console.js from this service's own API. Today's estate is
    bootstrapped into the page so the first paint needs no request and the HTML itself carries the pipelines and reasons."""
    boot = json.dumps(e, default=str).replace("</", "<\\/")
    return f"""<!doctype html><html lang=en><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>Integration 360</title>
<link rel=stylesheet href="/static/console.css"></head><body>
<div id=app><div class=wrap><h1 style="font-size:18px;color:#10193b">Integration 360 · {escape(e['business_date'])}</h1>
<noscript><p>{'date open: ' + escape(', '.join(e['outstanding'])) if e['date_open'] else 'accounting date closed'} · {e['alerts_open']} open alert(s). The board needs JavaScript; the same data is at <a href="/integration360/estate">/integration360/estate</a> and <a href="/docs">/docs</a>.</p>
<ul>{''.join(f"<li>{escape(p['name'])}: {escape(p['status'])} · {escape(str(p.get('reason') or ''))}</li>" for p in e['pipelines'])}</ul></noscript></div></div>
<script id=boot type="application/json">{boot}</script>
<script src="/static/console.js"></script></body></html>"""


app = create_app()
