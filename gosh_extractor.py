"""
INFINITOS CLIP - extractor dinámico de fuentes HLS de Gosh.
Usa Chromium/Playwright para cargar el reproductor y observar las respuestas
de red que contienen playlists HLS. Conserva una búsqueda estática como respaldo.

No elude DRM, autenticación, firmas ni controles de acceso.
"""
import asyncio
import html as html_lib
import ipaddress
import re
import socket
from urllib.parse import urlparse

import httpx
from fastapi import HTTPException
from pydantic import BaseModel
from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeoutError
from server import app

ALLOWED_PAGE_HOSTS = {"go1.sh", "gosh.com", "www.gosh.com", "gosh6.app", "video.gosh6.app"}
ALLOWED_MEDIA_SUFFIXES = (".gosh.com", ".gosh6.app", ".goshcdn.com")
ALLOWED_MEDIA_HOSTS = {"gosh.com", "www.gosh.com", "gosh6.app", "video.gosh6.app"}
MAX_PAGE_BYTES = 8 * 1024 * 1024
BROWSER_WAIT_MS = 25000
MAX_CAPTURED_PLAYLIST_BYTES = 2 * 1024 * 1024


class ExtractRequest(BaseModel):
    url: str


def valid_page_url(raw: str) -> str:
    parsed = urlparse(raw.strip())
    if parsed.scheme != "https" or parsed.hostname not in ALLOWED_PAGE_HOSTS:
        raise HTTPException(400, "Usa un enlace HTTPS de Gosh o go1.sh")
    return raw.strip()


def allowed_media_url(url: str) -> bool:
    try:
        p = urlparse(url)
        host = (p.hostname or "").lower()
        return (
            p.scheme == "https"
            and (host in ALLOWED_MEDIA_HOSTS or any(host.endswith(s) for s in ALLOWED_MEDIA_SUFFIXES))
            and ".m3u8" in p.path.lower()
        )
    except Exception:
        return False


def is_playlist_body(body: bytes) -> bool:
    if not body:
        return False
    sample = body[:4096].lstrip(b"\xef\xbb\xbf \r\n\t")
    return sample.startswith(b"#EXTM3U")


def normalize_page(text: str) -> str:
    text = html_lib.unescape(text)
    return (text.replace(r"\/", "/")
                .replace(r"\u0026", "&")
                .replace(r"\u003d", "=")
                .replace(r"\u003A", ":"))


def static_candidates(page: str):
    page = normalize_page(page)
    patterns = (
        r'https?://[^\s"\'<>\\]+?\.m3u8(?:\?[^\s"\'<>\\]*)?',
        r'//[^\s"\'<>\\]+?\.m3u8(?:\?[^\s"\'<>\\]*)?',
    )
    found = []
    for pattern in patterns:
        for match in re.findall(pattern, page, flags=re.IGNORECASE):
            candidate = match.rstrip("),;]")
            if candidate.startswith("//"):
                candidate = "https:" + candidate
            if allowed_media_url(candidate) and candidate not in found:
                found.append(candidate)
    return found


async def resolve_static(raw: str):
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(connect=12, read=25, write=10, pool=10),
            follow_redirects=True,
            max_redirects=8,
            headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/120 Safari/537.36"},
        ) as client:
            response = await client.get(raw)
            response.raise_for_status()
            final_url = str(response.url)
            if urlparse(final_url).hostname not in ALLOWED_PAGE_HOSTS:
                raise HTTPException(400, "El enlace redirigió fuera de los dominios permitidos")
            page = response.content[:MAX_PAGE_BYTES].decode(response.encoding or "utf-8", errors="replace")
            return final_url, static_candidates(page)
    except HTTPException:
        raise
    except httpx.TooManyRedirects:
        raise HTTPException(400, "El enlace tiene demasiadas redirecciones")
    except httpx.TimeoutException:
        return raw, []
    except httpx.HTTPError:
        return raw, []


async def browser_capture(raw: str):
    captured = {}
    tasks = []

    async def inspect_response(response):
        try:
            url = response.url
            if not allowed_media_url(url):
                return
            content_type = (response.headers.get("content-type") or "").lower()
            # Leer el cuerpo permite distinguir una playlist real de una URL con extensión engañosa.
            body = await response.body()
            if len(body) <= MAX_CAPTURED_PLAYLIST_BYTES and is_playlist_body(body):
                captured[url] = {
                    "url": url,
                    "content_type": content_type,
                    "bytes": len(body),
                    "has_variants": b"#EXT-X-STREAM-INF" in body,
                }
        except Exception:
            pass

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=True,
            args=["--no-sandbox", "--disable-dev-shm-usage", "--autoplay-policy=no-user-gesture-required"],
        )
        try:
            context = await browser.new_context(
                user_agent="Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36",
                viewport={"width": 1365, "height": 900},
                ignore_https_errors=False,
            )
            page = await context.new_page()
            page.on("response", lambda response: tasks.append(asyncio.create_task(inspect_response(response))))
            try:
                await page.goto(raw, wait_until="domcontentloaded", timeout=30000)
            except PlaywrightTimeoutError:
                # Puede que la página mantenga conexiones abiertas; seguimos observando.
                pass

            # El reproductor puede inicializarse después de cargar el DOM.
            try:
                await page.wait_for_timeout(3500)
                await page.evaluate("""() => {
                    const videos = Array.from(document.querySelectorAll('video'));
                    for (const v of videos) {
                        v.muted = true;
                        const p = v.play();
                        if (p && p.catch) p.catch(() => {});
                    }
                }""")
            except Exception:
                pass

            # Espera a que el reproductor solicite su manifiesto o termine el tiempo.
            await page.wait_for_timeout(BROWSER_WAIT_MS)
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

            # Último recurso: URLs visibles en los recursos registrados por el navegador.
            try:
                resources = await page.evaluate(
                    "() => performance.getEntriesByType('resource').map(x => x.name).filter(x => /\\.m3u8(?:\\?|$)/i.test(x))"
                )
                for url in resources:
                    if allowed_media_url(url) and url not in captured:
                        # Solo se añade si el navegador realmente solicitó esa URL.
                        captured[url] = {"url": url, "content_type": "", "bytes": 0, "has_variants": False}
            except Exception:
                pass
            return list(captured.values()), page.url
        finally:
            await browser.close()


@app.post("/api/extract-m3u8")
async def extract_m3u8(data: ExtractRequest):
    raw = valid_page_url(data.url)
    resolved_url, static_urls = await resolve_static(raw)

    try:
        browser_results, browser_url = await browser_capture(raw)
    except Exception as exc:
        browser_results = []
        browser_url = resolved_url
        browser_error = str(exc)[:240]
    else:
        browser_error = None

    # El navegador valida el contenido real de la respuesta. Las URL estáticas
    # se conservan como candidatas, pero no se anuncian como verificadas.
    verified = [item for item in browser_results if item.get("bytes", 0) > 0]
    if verified:
        # Preferir una playlist maestra cuando existe; si no, la primera válida.
        verified.sort(key=lambda item: (not item.get("has_variants", False), -item.get("bytes", 0)))
        chosen = verified[0]["url"]
        return {
            "status": "success",
            "message": "Fuente HLS detectada en las solicitudes del reproductor y validada como playlist.",
            "resolved_url": browser_url,
            "m3u8": chosen,
            "candidates": [item["url"] for item in verified[:5]],
            "method": "browser_network",
            "verified": True,
        }

    # Una URL vista en la pestaña pero cuyo cuerpo no se pudo leer se reporta
    # como no verificada; no se coloca automáticamente en el campo M3U8.
    if browser_results:
        return {
            "status": "not_verified",
            "message": "El reproductor solicitó una posible URL M3U8, pero no se pudo validar el contenido de la respuesta.",
            "resolved_url": browser_url,
            "m3u8": None,
            "candidates": [item["url"] for item in browser_results[:5]],
            "method": "browser_network",
            "verified": False,
        }

    if static_urls:
        return {
            "status": "not_verified",
            "message": "Se encontró una URL M3U8 escrita en la página, pero el reproductor no devolvió una playlist verificable. No se colocó automáticamente.",
            "resolved_url": resolved_url,
            "m3u8": None,
            "candidates": static_urls[:5],
            "method": "static_html",
            "verified": False,
        }

    message = (
        "La página abrió, pero no se detectó una playlist HLS pública en las solicitudes del reproductor. "
        "Puede que Gosh use otro formato, una URL firmada o una política del reproductor que impida leerla."
    )
    if browser_error:
        message += " Detalle técnico: " + browser_error
    return {
        "status": "not_found",
        "message": message,
        "resolved_url": browser_url,
        "m3u8": None,
        "candidates": [],
        "method": "browser_network",
        "verified": False,
    }
