
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, HttpUrl
import httpx
from urllib.parse import urlparse

app = FastAPI(title="INFINITOS CLIP DOWNLOADER")

ALLOWED_DOMAINS = ("gosh.com", "gosh6.app")

def check_url(url):
    parsed = urlparse(str(url))
    host = (parsed.hostname or "").lower()

    if parsed.scheme != "https":
        raise HTTPException(400, "Solo se permiten enlaces HTTPS")

    if not any(
        host == domain or host.endswith("." + domain)
        for domain in ALLOWED_DOMAINS
    ):
        raise HTTPException(403, "Dominio no autorizado")

class PlaylistRequest(BaseModel):
    url: HttpUrl

@app.get("/")
def home():
    return {
        "app": "INFINITOS CLIP DOWNLOADER",
        "status": "Servidor funcionando"
    }

@app.get("/health")
def health():
    return {"status": "ok"}

@app.post("/api/inspect-playlist")
async def inspect_playlist(data: PlaylistRequest):
    url = str(data.url)
    check_url(url)

    try:
        async with httpx.AsyncClient(
            follow_redirects=True,
            timeout=20
        ) as client:
            response = await client.get(
                url,
                headers={"User-Agent": "Mozilla/5.0"}
            )

        check_url(str(response.url))
        response.raise_for_status()

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(502, f"No se pudo consultar la lista: {e}")

    content = response.text

    if not content.lstrip().startswith("#EXTM3U"):
        raise HTTPException(400, "El enlace no contiene una playlist HLS válida")

    lines = [line.strip() for line in content.splitlines()]
    segments = [
        line for line in lines
        if line and not line.startswith("#")
    ]

    durations = []
    for line in lines:
        if line.startswith("#EXTINF:"):
            try:
                durations.append(float(line.split(":")[1].split(",")[0]))
            except (ValueError, IndexError):
                pass

    variants = sum(
        1 for line in lines
        if line.startswith("#EXT-X-STREAM-INF:")
    )

    return {
        "valid": True,
        "segments": len(segments),
        "duration_seconds": round(sum(durations), 2),
        "variants": variants,
        "playlist_type": "master" if variants else "media"
    }
  
