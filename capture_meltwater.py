"""
Meltwater Auto-Capture · Portadas PY (v3 → /ingest directo)
===================================================================
Abre el shareable report "PORTADAS PY" de Meltwater con Playwright
(sesión de navegador real), espera el snapshot `.json.gz`, lo baja en la misma
sesión, valida que traiga datos y POSTea el JSON COMPLETO al worker:

    POST https://portadaspyscrap.reports-dca.workers.dev/ingest
    headers: x-sync-token: <SYNC_TOKEN>

Sin Make en el medio: si el worker falla, el run de GitHub falla (visible).

Variables de entorno (secrets del repo):
  MELTWATER_URL        (requerido) URL pública del snapshot del reporte
  MELTWATER_PASSWORD   (opcional)  passcode del reporte público
  WORKER_INGEST_URL    (opcional)  default https://portadaspyscrap.reports-dca.workers.dev/ingest
  SYNC_TOKEN           (requerido) debe coincidir con el secret SYNC_TOKEN del worker

Debug (responses, page.html, log) queda en debug_output/; el workflow lo
comitea a latest_failure/ solo si el run falla (sin el snapshot_token).
"""

import asyncio
import os
import sys
import json
import gzip
import time
import random
import urllib.request
import urllib.error
import traceback
from pathlib import Path
from urllib.parse import urlparse
from playwright.async_api import async_playwright


# ── Config ───────────────────────────────────────────────────────────────────
def _req(name: str) -> str:
    val = os.environ.get(name)
    if not val:
        sys.exit(f"FALTA el secret/env requerido: {name}")
    return val


MELTWATER_URL = _req("MELTWATER_URL")
MELTWATER_PASSWORD = os.environ.get("MELTWATER_PASSWORD", "")
WORKER_INGEST_URL = os.environ.get("WORKER_INGEST_URL", "").strip() or \
    "https://portadaspyscrap.reports-dca.workers.dev/ingest"
SYNC_TOKEN = _req("SYNC_TOKEN")

MAX_WAIT_SECONDS = int(os.environ.get("MAX_WAIT_SECONDS", "300"))
POLL_INTERVAL_MS = int(os.environ.get("POLL_INTERVAL_MS", "5000"))
STALL_RELOAD_SECONDS = int(os.environ.get("STALL_RELOAD_SECONDS", "120"))
JITTER_SECONDS = int(os.environ.get("JITTER_SECONDS", "0"))
HEADLESS = os.environ.get("HEADLESS", "true").lower() != "false"
PROXY_URL = os.environ.get("PROXY_URL", "").strip()

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

DEBUG_DIR = Path("debug_output")
DEBUG_DIR.mkdir(exist_ok=True)


def compute_signal(data: dict) -> int:
    """Suma de 'señal' recorriendo tabs/rows/cards/fragments. 0 = snapshot vacío."""
    ip = (data or {}).get("insightPage") or {}
    signal = 0
    for t in ip.get("tabs") or []:
        for row in t.get("rows") or []:
            for card in row.get("cards") or []:
                for frag in card.get("fragments") or []:
                    d = frag.get("data") or {}
                    hits = d.get("hits")
                    if isinstance(hits, list):
                        signal += len(hits)
                    tot = d.get("total")
                    if isinstance(tot, (int, float)):
                        signal += tot
                    date = (d.get("aggs") or {}).get("date") or {}
                    for v in date.get("values") or []:
                        signal += (v.get("counts") or {}).get("doc") or 0
    return signal


async def fetch_gz(page, url: str):
    """Baja el .gz en la misma sesión y devuelve (signal, size, raw_json_bytes)."""
    resp = await page.request.get(url, timeout=45_000)
    if not resp.ok:
        print(f"  GET gz status {resp.status}", flush=True)
        return -1, 0, None
    body = await resp.body()
    size = len(body)
    if len(body) >= 2 and body[0] == 0x1F and body[1] == 0x8B:
        try:
            body = gzip.decompress(body)
        except Exception as e:
            print(f"  gzip.decompress fallo: {e}", flush=True)
            return -1, size, None
    try:
        # strict=False: el export puede traer saltos de línea crudos dentro de strings
        data = json.loads(body.decode("utf-8", errors="replace"), strict=False)
    except Exception as e:
        print(f"  json.loads fallo: {e}", flush=True)
        return -1, size, None
    # re-serializamos: JSON válido y estricto para el worker
    clean = json.dumps(data, ensure_ascii=False).encode("utf-8")
    return compute_signal(data), size, clean


def _proxy_kwargs():
    if not PROXY_URL:
        return {}
    p = urlparse(PROXY_URL)
    server = f"{p.scheme}://{p.hostname}" + (f":{p.port}" if p.port else "")
    proxy = {"server": server}
    if p.username:
        proxy["username"] = p.username
    if p.password:
        proxy["password"] = p.password
    print(f"→ Usando proxy: {server}", flush=True)
    return {"proxy": proxy}


async def capture_snapshot() -> bytes:
    gz = {"url": None}
    snapshot_statuses = []
    all_responses = []
    payload = None

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=HEADLESS,
            args=[
                "--no-sandbox",
                "--disable-blink-features=AutomationControlled",
                "--disable-dev-shm-usage",
                "--disable-features=IsolateOrigins,site-per-process",
            ],
        )
        context = await browser.new_context(
            viewport={"width": 1366, "height": 768},
            locale="es-ES",
            user_agent=BROWSER_UA,
            extra_http_headers={"Accept-Language": "es-ES,es;q=0.9,en;q=0.8"},
            **_proxy_kwargs(),
        )
        await context.add_init_script(
            "Object.defineProperty(navigator, 'webdriver', {get: () => undefined})"
        )
        page = await context.new_page()

        def on_response(response):
            url, st = response.url, response.status
            all_responses.append(f"{st} {url.split('?')[0][:160]}")
            if "snapshot" in url:
                snapshot_statuses.append(f"{st} {url.split('?')[0][:120]}")
            if "insightPageSnapshot.json.gz" in url and st == 200:
                gz["url"] = url
                print("✓ URL .gz detectada", flush=True)

        page.on("response", on_response)

        print("→ Navegando a Meltwater...", flush=True)
        await page.goto(MELTWATER_URL, wait_until="domcontentloaded", timeout=60_000)
        print(f"  page.title = {await page.title()}", flush=True)

        # ── Password gate ───────────────────────────────────────────────────
        try:
            await page.wait_for_selector("#passcode", timeout=20_000, state="attached")
            print("→ Password gate detectado, enviando passcode...", flush=True)
            await page.wait_for_function(
                "() => document.getElementById('passcode') && "
                "document.getElementById('submit') && "
                "typeof submitPasscode === 'function'",
                timeout=15_000,
            )
            await page.evaluate(
                """(pwd) => {
                    const input = document.getElementById('passcode');
                    input.value = pwd;
                    input.dispatchEvent(new Event('input', { bubbles: true }));
                    submitPasscode();
                }""",
                MELTWATER_PASSWORD,
            )
            await page.wait_for_load_state("domcontentloaded", timeout=30_000)
            await page.wait_for_timeout(2_000)
        except Exception:
            print("→ Sin password gate (¿reporte abierto?)", flush=True)

        try:
            await page.wait_for_load_state("networkidle", timeout=30_000)
        except Exception:
            pass

        # ── Espera del .gz (sin reloads agresivos) ──────────────────────────
        print(f"→ Esperando .gz (hasta {MAX_WAIT_SECONDS}s)...", flush=True)
        deadline = time.time() + MAX_WAIT_SECONDS
        last_reload = time.time()

        while time.time() < deadline:
            if gz["url"]:
                signal, size, raw = await fetch_gz(page, gz["url"])
                print(f"  señal={signal}  size={size}B", flush=True)
                if signal > 0 and raw:
                    payload = raw
                    print(f"✓ Snapshot CON datos (señal={signal}).", flush=True)
                    break
                print("⚠ Snapshot vacío (regenerando). Sigo esperando...", flush=True)
                gz["url"] = None

            if (time.time() - last_reload) > STALL_RELOAD_SECONDS:
                print(f"→ Stall > {STALL_RELOAD_SECONDS}s. Reload suave.", flush=True)
                try:
                    await page.reload(wait_until="domcontentloaded", timeout=45_000)
                    await page.wait_for_load_state("networkidle", timeout=30_000)
                except Exception:
                    pass
                last_reload = time.time()

            await page.wait_for_timeout(POLL_INTERVAL_MS)

        try:
            await page.screenshot(path=str(DEBUG_DIR / "final.png"))
        except Exception:
            pass
        try:
            (DEBUG_DIR / "page.html").write_text((await page.content())[:50_000])
        except Exception:
            pass
        (DEBUG_DIR / "responses.txt").write_text("\n".join(all_responses))
        (DEBUG_DIR / "snapshot_statuses.txt").write_text("\n".join(snapshot_statuses))

        await browser.close()

    if not payload:
        diag = "\n".join(snapshot_statuses[-10:]) or "(sin requests a /snapshot)"
        raise RuntimeError(
            f"No se obtuvo un .gz con datos en {MAX_WAIT_SECONDS}s.\n"
            f"Últimos estados del endpoint snapshot:\n{diag}\n"
            f"502 persistente = Meltwater bloquea la IP de salida."
        )
    return payload


def post_to_worker(payload: bytes) -> int:
    print(f"→ POST a {WORKER_INGEST_URL} ({len(payload)//1024} KB)...", flush=True)
    req = urllib.request.Request(
        WORKER_INGEST_URL, data=payload, method="POST",
        headers={
            "Content-Type": "application/json",
            "x-sync-token": SYNC_TOKEN,
            # UA de navegador: el default Python-urllib da 403 (Cloudflare code 1010)
            "User-Agent": BROWSER_UA,
            "Accept": "application/json, text/plain, */*",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=90) as resp:
            body = resp.read().decode("utf-8", errors="replace")[:300]
            print(f"✓ Worker respondió {resp.status}: {body}", flush=True)
            return resp.status
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")[:500]
        print(f"✗ Worker respondió {e.code}: {body}", flush=True)
        return e.code


async def main():
    try:
        if JITTER_SECONDS > 0:
            d = random.randint(0, JITTER_SECONDS)
            print(f"→ Jitter: {d}s", flush=True)
            await asyncio.sleep(d)

        payload = await capture_snapshot()
        status = post_to_worker(payload)
        if status != 200:
            sys.exit(f"El worker devolvió status {status} (422 = snapshot vacío, 401 = SYNC_TOKEN, 403 = Cloudflare).")
        print("✓ Pipeline completo OK.", flush=True)
    except SystemExit:
        raise
    except Exception as e:
        print(f"\n✗ ERROR: {e}", flush=True)
        traceback.print_exc()
        (DEBUG_DIR / "error.txt").write_text(f"{e}\n\n{traceback.format_exc()}")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
