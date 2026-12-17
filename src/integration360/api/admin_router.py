"""The connector admin page and its JSON: see the state of every connector,
enter an address, a user id and a password, test it, and apply. Changes need
I360_ADMIN_TOKEN (HTTP Basic, any user name, the token as the password);
without the token the page shows state only. Secrets are never returned."""
from __future__ import annotations

import base64
import secrets as _secrets
from html import escape

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse

from .. import admin
from ..adapters import build
from ..config import settings

router = APIRouter()


def _authorised(request: Request) -> bool:
    token = settings().__dict__.get("admin_token") or __import__("os").environ.get("I360_ADMIN_TOKEN", "")
    if not token:
        return False
    h = request.headers.get("authorization", "")
    if h.startswith("Basic "):
        try:
            _, _, pw = base64.b64decode(h[6:]).decode().partition(":")
        except Exception:  # noqa: BLE001
            return False
        return _secrets.compare_digest(pw, token)
    if h.startswith("Bearer "):
        return _secrets.compare_digest(h[7:], token)
    return False


def _require(request: Request):
    import os
    if not os.environ.get("I360_ADMIN_TOKEN", ""):
        raise HTTPException(403, "I360_ADMIN_TOKEN is not set: the admin page is read-only. Set it with `integration360 admin` or in the deployment.")
    if not _authorised(request):
        raise HTTPException(401, "admin token required", headers={"WWW-Authenticate": 'Basic realm="Integration 360 admin"'})


@router.get("/admin/config")
def config(request: Request):
    return {"connectors": [{**{k: v for k, v in c.items() if k != "fields"}, "fields": [{**f, "value": admin.current()[f["env"]]} for f in c["fields"]]} for c in admin.CONNECTORS],
            "writable": bool(__import__("os").environ.get("I360_ADMIN_TOKEN", "")), "secrets_file": str(admin.secrets_file())}


@router.get("/admin/status")
def status():
    return {"connectors": admin.check_all()}


@router.post("/admin/test/{key}")
def test(key: str, request: Request):
    _require(request)
    if key not in {c["key"] for c in admin.CONNECTORS}:
        raise HTTPException(404, "unknown connector")
    return admin.check(key)


@router.post("/admin/config")
async def save(request: Request):
    """Body: {"values": {ENV: value, ...}}. An empty string clears a value; a secret left out stays as it is."""
    _require(request)
    body = await request.json()
    values = (body or {}).get("values") or {}
    try:
        res = admin.apply(values, persist=bool((body or {}).get("persist", True)))
    except ValueError as e:
        raise HTTPException(400, str(e)) from e
    # rebuild the sources so the running service uses the new connectors at once
    request.app.state.settings = settings()
    request.app.state.sources = build(settings())
    sch = getattr(request.app.state, "scheduler", None)
    if sch is not None:
        sch.src = request.app.state.sources
    keys = [c["key"] for c in admin.CONNECTORS if any(f["env"] in values for f in c["fields"])]
    return {**res, "checks": [{"key": k, **admin.check(k)} for k in keys]}


@router.get("/admin", response_class=HTMLResponse, include_in_schema=False)
def page(request: Request):
    import os
    writable = bool(os.environ.get("I360_ADMIN_TOKEN", ""))
    cur = admin.current()
    cards = []
    for c in admin.CONNECTORS:
        rows = "".join(
            f"<label>{escape(f['label'])}<input name='{f['env']}' type='{'password' if f['secret'] else 'text'}' "
            f"placeholder='{escape(('(set; leave blank to keep)' if cur[f['env']] == 'set' else f['placeholder']) if f['secret'] else f['placeholder'])}' "
            f"value='{'' if f['secret'] else escape(cur[f['env']])}' autocomplete='off' {'disabled' if not writable else ''}></label>" for f in c["fields"])
        cards.append(f"<section class=card data-key='{c['key']}'><h2>{escape(c['title'])}</h2><p class=why>{escape(c['why'])}</p>{rows}"
                     f"<div class=row><button type=button class=test data-key='{c['key']}' {'disabled' if not writable else ''}>Test</button>"
                     f"<button type=button class=save data-key='{c['key']}' {'disabled' if not writable else ''}>Save and apply</button><span class=state id='st-{c['key']}'></span></div></section>")
    note = ("" if writable else "<p class=warn>I360_ADMIN_TOKEN is not set, so this page is read-only. Set it with <code>integration360 admin</code> or in the deployment, then reload.</p>")
    return HTMLResponse(f"""<!doctype html><html lang=en><head><meta charset=utf-8><title>Integration 360 admin</title>
<style>body{{font-family:Inter,system-ui,sans-serif;margin:0;padding:24px;background:#f4f6f9;color:#10193b}}h1{{font-size:20px;margin:0 0 4px}}.sub{{color:#5c7c94;font-size:13px;margin-bottom:16px}}
.grid{{display:grid;grid-template-columns:repeat(auto-fill,minmax(420px,1fr));gap:14px}}.card{{background:#fff;border:1px solid #d6dde6;border-radius:10px;padding:14px 16px}}h2{{font-size:14px;margin:0 0 2px}}
.why{{color:#5c7c94;font-size:12px;margin:0 0 10px}}label{{display:block;font-size:12px;color:#5c7c94;margin:6px 0}}input{{display:block;width:100%;box-sizing:border-box;margin-top:3px;padding:7px 9px;border:1px solid #d6dde6;border-radius:6px;font-size:13px;color:#10193b}}
.row{{display:flex;gap:8px;align-items:center;margin-top:10px}}button{{padding:6px 12px;border-radius:6px;border:1px solid #d6dde6;background:#fff;font-size:12.5px;cursor:pointer}}button.save{{background:#10193b;color:#fff;border-color:#10193b}}
.state{{font-size:12px}}.ok{{color:#0e8f7e}}.failed{{color:#cc3344}}.off{{color:#b8800f}}.warn{{background:#fff4e0;border:1px solid #f0d49a;padding:8px 12px;border-radius:8px;font-size:12.5px}}code{{font-size:12px}}</style></head><body>
<h1>Integration 360 · connectors</h1><div class=sub>Values are kept in <code>{escape(str(admin.secrets_file()))}</code> (owner read/write only, ignored by git) and applied to the running service at once. Secrets are never shown back. <a href="/">estate</a> · <a href="/docs">API</a></div>
{note}<div class=grid>{''.join(cards)}</div>
<script>
const h = {{'content-type':'application/json'}};
async function state(){{ const r = await fetch('admin/status'); const j = await r.json(); for (const c of j.connectors) {{ const el = document.getElementById('st-'+c.key); el.textContent = c.detail; el.className = 'state '+c.state; }} }}
document.querySelectorAll('button.test').forEach(b => b.onclick = async () => {{ const k = b.dataset.key; const el = document.getElementById('st-'+k); el.textContent = 'testing…'; el.className='state';
  const r = await fetch('admin/test/'+k, {{method:'POST', headers:h}}); const j = await r.json(); el.textContent = j.detail || r.statusText; el.className = 'state '+(j.state||'failed'); }});
document.querySelectorAll('button.save').forEach(b => b.onclick = async () => {{ const k = b.dataset.key; const card = document.querySelector(`.card[data-key='${{k}}']`); const values = {{}};
  for (const i of card.querySelectorAll('input')) {{ if (i.type === 'password' && i.value === '') continue; values[i.name] = i.value; }}
  const el = document.getElementById('st-'+k); el.textContent = 'saving…'; el.className='state';
  const r = await fetch('admin/config', {{method:'POST', headers:h, body: JSON.stringify({{values}})}}); const j = await r.json();
  if (!r.ok) {{ el.textContent = j.detail || r.statusText; el.className = 'state failed'; return; }}
  const c = (j.checks||[]).find(x => x.key === k); el.textContent = c ? c.detail : 'saved'; el.className = 'state '+(c ? c.state : 'ok');
  for (const i of card.querySelectorAll('input[type=password]')) {{ if (i.value) {{ i.value=''; i.placeholder='(set; leave blank to keep)'; }} }} }});
state();
</script></body></html>""")
