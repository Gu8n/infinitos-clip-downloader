
import asyncio
import os
import shutil
import tempfile
from urllib.parse import urlparse
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel
from starlette.background import BackgroundTask
import httpx

app = FastAPI(title="INFINITOS CLIP DOWNLOADER")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://gu8n.github.io"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

ALLOWED_HOSTS = {
    "gosh.com",
    "www.gosh.com",
    "gosh6.app",
    "video.gosh6.app",
}


class PlaylistRequest(BaseModel):
    url: str


class ClipRequest(BaseModel):
    url: str
    start: str
    end: str


def validate_url(url):
    parsed = urlparse(url.strip())

    if parsed.scheme != "https":
        raise HTTPException(400, "La URL debe usar HTTPS")

    if parsed.hostname not in ALLOWED_HOSTS:
        raise HTTPException(400, "Dominio no permitido")

    if not parsed.path.lower().endswith(".m3u8") and ".m3u8/" not in parsed.path.lower():
        raise HTTPException(400, "Necesitas una URL M3U8 directa")

    return url.strip()


def parse_time(value):
    try:
        parts = value.strip().split(":")

        if len(parts) == 3:
            hours, minutes, seconds = parts
            total = int(hours) * 3600 + int(minutes) * 60 + float(seconds)
        elif len(parts) == 2:
            minutes, seconds = parts
            total = int(minutes) * 60 + float(seconds)
        else:
            total = float(value)

        if total < 0:
            raise ValueError()

        return total

    except (ValueError, TypeError):
        raise HTTPException(
            400,
            "Tiempo inválido. Usa HH:MM:SS"
        )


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
    url = validate_url(data.url)

    try:
        async with httpx.AsyncClient(
            timeout=25,
            follow_redirects=True
        ) as client:
            response = await client.get(url)

        response.raise_for_status()
        content = response.text

        if not content.lstrip().startswith("#EXTM3U"):
            raise HTTPException(400, "Playlist HLS no válida")

        segments = content.count("#EXTINF:")
        duration = 0.0

        for line in content.splitlines():
            if line.startswith("#EXTINF:"):
                try:
                    duration += float(
                        line.split(":")[1].split(",")[0]
                    )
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


@app.post("/api/create-clip")
async def create_clip(data: ClipRequest):
    url = validate_url(data.url)

    start = parse_time(data.start)
    end = parse_time(data.end)
    duration = end - start

    if duration <= 0:
        raise HTTPException(400, "El final debe ser posterior al inicio")

    if duration > 180:
        raise HTTPException(400, "Por ahora el límite es de 3 minutos")

    ffmpeg = shutil.which("ffmpeg")

    if not ffmpeg:
        raise HTTPException(500, "FFmpeg no está disponible")

    file_descriptor, output_path = tempfile.mkstemp(suffix=".mp4")
    os.close(file_descriptor)

    command = [
        ffmpeg,
        "-y",
        "-hide_banner",
        "-loglevel", "error",
        "-ss", str(start),
        "-i", url,
        "-t", str(duration),
        "-map", "0:v:0",
        "-map", "0:a:0?",
        "-c:v", "libx264",
        "-preset", "ultrafast",
        "-crf", "26",
        "-c:a", "aac",
        "-b:a", "128k",
        "-movflags", "+faststart",
        output_path
    ]

    try:
        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )

        try:
            stdout, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout=240
            )
        except asyncio.TimeoutError:
            process.kill()
            await process.communicate()
            raise HTTPException(
                504,
                "El procesamiento tardó demasiado. Intenta con un fragmento más corto."
            )

        if process.returncode != 0:
            error = stderr.decode(errors="replace")[-1200:]
            raise HTTPException(
                502,
                "No se pudo crear el MP4: " + error
            )

        if not os.path.exists(output_path) or os.path.getsize(output_path) == 0:
            raise HTTPException(502, "El archivo MP4 quedó vacío")

        return FileResponse(
            output_path,
            media_type="video/mp4",
            filename="infinitos-clip.mp4",
            background=BackgroundTask(
                lambda: os.path.exists(output_path) and os.remove(output_path)
            )
        )

    except HTTPException:
        if os.path.exists(output_path):
            os.remove(output_path)
        raise

    except Exception:
        if os.path.exists(output_path):
            os.remove(output_path)
        raise HTTPException(500, "Error procesando el fragmento")
