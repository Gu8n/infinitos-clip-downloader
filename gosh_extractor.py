"""
INFINITOS CLIP - complemento extractor Gosh.
Mantiene el servidor original: importa server.app y añade /api/extract-m3u8.
En Render usa: uvicorn gosh_extractor:app --host 0.0.0.0 --port $PORT
"""
import re
import html as html_lib
from urllib.parse import urlparse
import httpx
from fastapi import HTTPException
from pydantic import BaseModel
from server import app

ALLOWED_PAGE_HOSTS = {"go1.sh", "gosh.com", "www.gosh.com", "gosh6.app", "video.gosh6.app"}
ALLOWED_MEDIA_HOSTS = {"gosh.com", "www.gosh.com", "gosh6.app", "video.gosh6.app"}

class ExtractRequest(BaseModel):
    url: str

@app.post("/api/extract-m3u8")
async def extract_m3u8(data: ExtractRequest):
    raw = data.url.strip()
    parsed = urlparse(raw)
    if parsed.scheme != "https" or parsed.hostname not in ALLOWED_PAGE_HOSTS:
        raise HTTPException(400, "Usa un enlace HTTPS de Gosh o go1.sh")

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(connect=12, read=25, write=10, pool=10),
            follow_redirects=True,
            max_redirects=8,
            headers={"User-Agent": "Mozilla/5.0 (compatible; INFINITOSCLIP/1.0)"}
        ) as client:
            response = await client.get(raw)
            response.raise_for_status()
            resolved_url = str(response.url)
            if urlparse(resolved_url).hostname not in ALLOWED_MEDIA_HOSTS:
                raise HTTPException(400, "El enlace redirigió fuera de los dominios permitidos")
            page = response.content[:8 * 1024 * 1024].decode(
                response.encoding or "utf-8", errors="replace"
            )
    except HTTPException:
        raise
    except httpx.TooManyRedirects:
        raise HTTPException(400, "El enlace tiene demasiadas redirecciones")
    except httpx.TimeoutException:
        raise HTTPException(504, "Gosh tardó demasiado en responder")
    except httpx.HTTPError:
        raise HTTPException(502, "No se pudo abrir la publicación de Gosh")

    page = html_lib.unescape(page)
    page = (page.replace(r"\/", "/")
                .replace(r"\u0026", "&")
                .replace(r"\u003d", "=")
                .replace(r"\u003A", ":"))

    # Solo busca URLs literales presentes en el HTML/JSON recibido.
    # No intenta saltarse sesiones, firmas, DRM ni controles de acceso.
    patterns = (
        r'https?://[^\s"\'<>\\]+?\.m3u8(?:\?[^\s"\'<>\\]*)?',
        r'//[^\s"\'<>\\]+?\.m3u8(?:\?[^\s"\'<>\\]*)?',
    )
    candidates = []
    for pattern in patterns:
        for match in re.findall(pattern, page, flags=re.IGNORECASE):
            candidate = match.rstrip("),;]")
            if candidate.startswith("//"):
                candidate = "https:" + candidate
            p = urlparse(candidate)
            if (p.scheme == "https" and p.hostname in ALLOWED_MEDIA_HOSTS
                    and ".m3u8" in p.path.lower()
                    and candidate not in candidates):
                candidates.append(candidate)

    if not candidates:
        return {
            "status": "not_found",
            "message": (
                "La página abrió, pero no expuso una URL M3U8 en su HTML. "
                "Puede que el reproductor la solicite dinámicamente o requiera "
                "una sesión. No se generó una dirección inventada."
            ),
            "resolved_url": resolved_url,
            "m3u8": None,
            "candidates": []
        }

    return {
        "status": "success",
        "message": "Se encontró una posible fuente HLS en la página.",
        "resolved_url": resolved_url,
        "m3u8": candidates[0],
        "candidates": candidates[:5]
    }
