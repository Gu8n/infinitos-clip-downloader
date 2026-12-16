from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from urllib.parse import urlparse
import httpx

app = FastAPI(title="INFINITOS CLIP DOWNLOADER")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://gu8n.github.io"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


class PlaylistRequest(BaseModel):
    url: str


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
    url = data.url.strip()
    parsed = urlparse(url)

    if parsed.scheme != "https":
        raise HTTPException(400, "La URL debe usar HTTPS")

    if parsed.hostname not in ["gosh.com", "www.gosh.com", "gosh6.app", "video.gosh6.app"]:
        raise HTTPException(400, "Dominio no permitido")

    if not parsed.path.lower().endswith(".m3u8") and ".m3u8/" not in parsed.path.lower():
        raise HTTPException(400, "Debes proporcionar una URL M3U8 directa")

    try:
        async with httpx.AsyncClient(
            timeout=25,
            follow_redirects=True
        ) as client:
            response = await client.get(url)

        response.raise_for_status()
        content = response.text

        if not content.lstrip().startswith("#EXTM3U"):
            raise HTTPException(400, "El enlace no contiene una playlist HLS válida")

        segments = content.count("#EXTINF:")
        duration = 0.0

        for line in content.splitlines():
            if line.startswith("#EXTINF:"):
                try:
                    duration += float(line.split(":")[1].split(",")[0])
                except (ValueError, IndexError):
                    pass

        variants = content.count("#EXT-X-STREAM-INF:")

        return {
            "status": "success",
            "message": "Playlist encontrada",
            "segments": segments,
            "duration_seconds": round(duration, 2),
            "variants": variants
        }

    except httpx.HTTPError:
        raise HTTPException(502, "No se pudo acceder a la playlist")
