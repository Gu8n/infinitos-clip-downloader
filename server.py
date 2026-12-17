
import asyncio
import os
import shutil
import tempfile
import math
import statistics
import array
import sys
import uuid

from urllib.parse import urlparse
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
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

BLOCK_SECONDS = 900
MAX_ANALYSIS_SECONDS = 21600
MAX_MOMENTS = 10
MAX_PLAYLIST_BYTES = 8 * 1024 * 1024

analysis_tasks = {}


class PlaylistRequest(BaseModel):
    url: str


class ClipRequest(BaseModel):
    url: str
    start: str
    end: str


class DetectRequest(BaseModel):
    url: str
    start_seconds: int = Field(default=0, ge=0)
    duration_mode: str = "mixed"


class FullAnalysisRequest(BaseModel):
    url: str
    duration_mode: str = "mixed"


def validate_url(url):
    parsed = urlparse(url.strip())

    if parsed.scheme != "https":
        raise HTTPException(400, "La URL debe usar HTTPS")

    if parsed.hostname not in ALLOWED_HOSTS:
        raise HTTPException(400, "Dominio no permitido")

    if (
        not parsed.path.lower().endswith(".m3u8")
        and ".m3u8/" not in parsed.path.lower()
    ):
        raise HTTPException(400, "Necesitas una URL M3U8 directa")

    return url.strip()


def validate_duration_mode(mode):
    if mode not in {"30", "45", "60", "mixed"}:
        raise HTTPException(400, "Duración no válida")


def parse_time(value):
    try:
        parts = value.strip().split(":")

        if len(parts) == 3:
            h, m, s = parts
            total = int(h) * 3600 + int(m) * 60 + float(s)
        elif len(parts) == 2:
            m, s = parts
            total = int(m) * 60 + float(s)
        else:
            total = float(value)

        if total < 0:
            raise ValueError()

        return total

    except (ValueError, TypeError):
        raise HTTPException(400, "Tiempo inválido. Usa HH:MM:SS")


def format_time(seconds):
    seconds = max(0, int(seconds))
    h = seconds // 3600
    m = (seconds % 3600) // 60
    s = seconds % 60
    return f"{h:02d}:{m:02d}:{s:02d}"


async def get_playlist_info(url):
    segments = 0
    duration = 0.0
    variants = 0
    total_bytes = 0

    try:
        timeout = httpx.Timeout(
            connect=10,
            read=20,
            write=10,
            pool=10
        )

        async with httpx.AsyncClient(
            timeout=timeout,
            follow_redirects=True
        ) as client:

            async with client.stream("GET", url) as response:
                response.raise_for_status()

                final_host = urlparse(str(response.url)).hostname

                if final_host not in ALLOWED_HOSTS:
                    raise HTTPException(
                        400,
                        "La playlist redirigió a un dominio no permitido"
                    )

                if not response.headers.get(
                    "content-type", ""
                ).lower().startswith(
                    ("application/vnd.apple.mpegurl", "application/x-mpegurl", "audio/mpegurl", "text/plain")
                ):
                    pass

                if not response.headers.get("content-length"):
                    pass
                elif int(response.headers["content-length"]) > MAX_PLAYLIST_BYTES:
                    raise HTTPException(
                        413,
                        "La playlist supera el tamaño permitido"
                    )

                first_line = True

                async for line in response.aiter_lines():
                    total_bytes += len(line.encode("utf-8", errors="ignore")) + 1

                    if total_bytes > MAX_PLAYLIST_BYTES:
                        raise HTTPException(
                            413,
                            "La playlist es demasiado grande"
                        )

                    line = line.strip()

                    if not line:
                        continue

                    if first_line:
                        first_line = False
                        if not line.startswith("#EXTM3U"):
                            raise HTTPException(
                                400,
                                "Playlist HLS no válida"
                            )

                    if line.startswith("#EXTINF:"):
                        try:
                            value = line.split(":", 1)[1].split(",", 1)[0]
                            duration += float(value)
                            segments += 1
                        except (ValueError, IndexError):
                            continue

                    elif line.startswith("#EXT-X-STREAM-INF:"):
                        variants += 1

        return {
            "segments": segments,
            "duration_seconds": round(duration, 2),
            "variants": variants
        }

    except HTTPException:
        raise
    except httpx.TimeoutException:
        raise HTTPException(
            504,
            "La playlist tardó demasiado en responder"
        )
    except httpx.HTTPError:
        raise HTTPException(
            502,
            "No se pudo acceder a la playlist"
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
    info = await get_playlist_info(url)

    if info["segments"] == 0:
        raise HTTPException(
            400,
            "No se encontraron segmentos de video. Comprueba que sea una playlist de medios y no una playlist maestra."
        )

    return {
        "status": "success",
        "message": "Playlist encontrada",
        **info
    }


async def scan_audio(url, start_seconds, duration=900):
    ffmpeg = shutil.which("ffmpeg")

    if not ffmpeg:
        raise HTTPException(500, "FFmpeg no está disponible")

    command = [
        ffmpeg,
        "-hide_banner",
        "-loglevel", "error",
        "-ss", str(start_seconds),
        "-i", url,
        "-t", str(duration),
        "-vn",
        "-ac", "1",
        "-ar", "8000",
        "-f", "s16le",
        "pipe:1"
    ]

    process = await asyncio.create_subprocess_exec(
        *command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL
    )

    levels = []
    buffer = bytearray()
    bytes_per_second = 16000

    try:
        while True:
            chunk = await process.stdout.read(16000)

            if not chunk:
                break

            buffer.extend(chunk)

            while len(buffer) >= bytes_per_second:
                raw = buffer[:bytes_per_second]
                del buffer[:bytes_per_second]

                samples = array.array("h")
                samples.frombytes(raw)

                if sys.byteorder != "little":
                    samples.byteswap()

                if samples:
                    square_sum = sum(x * x for x in samples)
                    rms = math.sqrt(square_sum / len(samples))
                    db = 20 * math.log10(max(rms, 1) / 32768)
                    levels.append(db)

        if len(buffer) >= 2:
            usable = len(buffer) - len(buffer) % 2
            samples = array.array("h")
            samples.frombytes(buffer[:usable])

            if sys.byteorder != "little":
                samples.byteswap()

            if samples:
                square_sum = sum(x * x for x in samples)
                rms = math.sqrt(square_sum / len(samples))
                levels.append(
                    20 * math.log10(max(rms, 1) / 32768)
                )

        return_code = await process.wait()

        if return_code != 0 and not levels:
            raise HTTPException(
                502,
                "No se pudo analizar el audio de esta transmisión"
            )

    except BaseException:
        if process.returncode is None:
            process.kill()
            await process.wait()
        raise

    if not levels:
        raise HTTPException(
            422,
            "No se encontró audio analizable en este tramo"
        )

    return levels


def detect_regions(levels):
    if len(levels) < 3:
        return []

    smooth = []

    for i in range(len(levels)):
        window = levels[max(0, i - 2):min(len(levels), i + 3)]
        smooth.append(statistics.mean(window))

    baseline = statistics.median(smooth)
    deviations = [abs(x - baseline) for x in smooth]
    mad = statistics.median(deviations)

    threshold = max(-42, baseline + max(3, mad * 1.5))
    active = [x >= threshold for x in smooth]

    regions = []
    start = None
    last_active = None

    for i, is_active in enumerate(active):
        if is_active:
            if start is None:
                start = i
            last_active = i

        elif start is not None and i - last_active > 5:
            if last_active - start + 1 >= 2:
                regions.append((start, last_active))
            start = None
            last_active = None

    if start is not None and last_active is not None:
        if last_active - start + 1 >= 2:
            regions.append((start, last_active))

    results = []

    for start, end in regions:
        values = smooth[start:end + 1]
        peak = max(values)
        average = statistics.mean(values)

        active_ratio = sum(
            1 for x in values if x >= threshold
        ) / len(values)

        score = (
            max(0, peak - baseline) * 0.55
            + max(0, average - baseline) * 0.30
            + active_ratio * 10
        )

        results.append({
            "start": start,
            "end": end,
            "peak": peak,
            "average": average,
            "score": round(score, 1)
        })

    if not results:
        candidates = []

        for start in range(0, len(smooth) - 5, 15):
            end = min(len(smooth), start + 30)
            values = smooth[start:end]

            average = statistics.mean(values)
            peak = max(values)
            variation = statistics.pstdev(values) if len(values) > 1 else 0

            score = (
                max(0, average - baseline) * 0.6
                + variation * 1.5
                + max(0, peak - average) * 0.3
            )

            candidates.append({
                "start": start,
                "end": end - 1,
                "peak": peak,
                "average": average,
                "score": round(score, 1)
            })

        candidates.sort(
            key=lambda x: x["score"],
            reverse=True
        )

        for candidate in candidates:
            center = (candidate["start"] + candidate["end"]) // 2

            if all(
                abs(center - (old["start"] + old["end"]) // 2) >= 30
                for old in results
            ):
                results.append(candidate)

            if len(results) >= 10:
                break

    return results


def build_moment(region, block_start, duration_mode):
    center = (region["start"] + region["end"]) // 2
    event_duration = region["end"] - region["start"] + 1

    if duration_mode == "mixed":
        if event_duration >= 20 and region["score"] >= 15:
            clip_duration = 60
        elif event_duration >= 10:
            clip_duration = 45
        else:
            clip_duration = 30
    else:
        clip_duration = int(duration_mode)

    absolute_center = block_start + center
    clip_start = max(0, absolute_center - clip_duration // 2)

    return {
        "start": format_time(clip_start),
        "end": format_time(clip_start + clip_duration),
        "duration_seconds": clip_duration,
        "peak_db": round(region["peak"], 1),
        "score": region["score"],
        "time_seconds": absolute_center,
        "event_seconds": event_duration
    }


def choose_best_moments(candidates):
    candidates.sort(
        key=lambda x: x["score"],
        reverse=True
    )

    selected = []

    for moment in candidates:
        center = moment["time_seconds"]

        if all(
            abs(center - old["time_seconds"]) >= 20
            for old in selected
        ):
            selected.append(moment)

        if len(selected) >= MAX_MOMENTS:
            break

    selected.sort(
        key=lambda x: x["time_seconds"]
    )

    return selected


async def run_full_analysis(task_id, url, duration_mode, total_seconds):
    task = analysis_tasks[task_id]
    total_blocks = math.ceil(total_seconds / BLOCK_SECONDS)

    task["status"] = "running"
    task["total_blocks"] = total_blocks
    task["current_block"] = 0
    task["progress_percent"] = 0
    task["moments"] = []

    candidates = []
    seconds_analyzed = 0

    try:
        for block_index in range(total_blocks):
            block_start = block_index * BLOCK_SECONDS
            block_duration = min(
                BLOCK_SECONDS,
                total_seconds - block_start
            )

            task["current_block"] = block_index + 1
            task["message"] = (
                f"Analizando bloque {block_index + 1} de {total_blocks}"
            )

            levels = await asyncio.wait_for(
                scan_audio(url, block_start, block_duration),
                timeout=240
            )

            seconds_analyzed += len(levels)

            regions = detect_regions(levels)

            for region in regions:
                candidates.append(
                    build_moment(
                        region,
                        block_start,
                        duration_mode
                    )
                )

            task["moments"] = choose_best_moments(
                candidates.copy()
            )
            task["moments_found"] = len(task["moments"])
            task["seconds_analyzed"] = seconds_analyzed
            task["progress_percent"] = round(
                (block_index + 1) / total_blocks * 100
            )

        task["moments"] = choose_best_moments(candidates)
        task["moments_found"] = len(task["moments"])
        task["seconds_analyzed"] = seconds_analyzed
        task["status"] = "completed"
        task["progress_percent"] = 100
        task["message"] = "Análisis completo terminado"

    except asyncio.CancelledError:
        task["status"] = "cancelled"
        task["message"] = "Análisis cancelado"
        raise

    except Exception as error:
        task["status"] = "failed"
        task["message"] = str(error)[:500]


@app.post("/api/start-full-analysis")
async def start_full_analysis(data: FullAnalysisRequest):
    url = validate_url(data.url)
    validate_duration_mode(data.duration_mode)

    info = await get_playlist_info(url)
    total_seconds = info["duration_seconds"]

    if info["segments"] == 0 or total_seconds <= 0:
        raise HTTPException(
            400,
            "No se pudo determinar la duración de la transmisión"
        )

    if total_seconds > MAX_ANALYSIS_SECONDS:
        raise HTTPException(
            400,
            "La transmisión supera el límite de análisis de 6 horas"
        )

    task_id = str(uuid.uuid4())

    analysis_tasks[task_id] = {
        "task_id": task_id,
        "status": "queued",
        "message": "Preparando análisis",
        "current_block": 0,
        "total_blocks": math.ceil(total_seconds / BLOCK_SECONDS),
        "progress_percent": 0,
        "total_seconds": total_seconds,
        "seconds_analyzed": 0,
        "moments_found": 0,
        "moments": []
    }

    asyncio.create_task(
        run_full_analysis(
            task_id,
            url,
            data.duration_mode,
            total_seconds
        )
    )

    return {
        "status": "success",
        "message": "Análisis completo iniciado",
        "task_id": task_id,
        "total_seconds": total_seconds,
        "total_blocks": math.ceil(total_seconds / BLOCK_SECONDS)
    }


@app.get("/api/analysis-status/{task_id}")
async def get_analysis_status(task_id: str):
    task = analysis_tasks.get(task_id)

    if not task:
        raise HTTPException(
            404,
            "No se encontró el análisis. Puede que el servidor se haya reiniciado."
        )

    return task


@app.post("/api/detect-moments")
async def detect_moments(data: DetectRequest):
    url = validate_url(data.url)

    if data.start_seconds > 86400:
        raise HTTPException(
            400,
            "El inicio supera el límite permitido"
        )

    validate_duration_mode(data.duration_mode)

    try:
        levels = await asyncio.wait_for(
            scan_audio(url, data.start_seconds, 900),
            timeout=240
        )
    except asyncio.TimeoutError:
        raise HTTPException(
            504,
            "El análisis tardó demasiado. Prueba otro tramo."
        )

    regions = detect_regions(levels)

    moments = [
        build_moment(region, data.start_seconds, data.duration_mode)
        for region in regions
    ]

    moments = choose_best_moments(moments)

    return {
        "status": "success",
        "message": "Análisis de actividad terminado",
        "seconds_analyzed": len(levels),
        "baseline_db": round(statistics.median(levels), 1),
        "moments_found": len(moments),
        "moments": moments,
        "note": (
            "Se analizan picos e intensidad de audio. "
            "Todavía no se reconocen palabras, risas ni emociones."
        )
    }


@app.post("/api/create-clip")
async def create_clip(data: ClipRequest):
    url = validate_url(data.url)

    start = parse_time(data.start)
    end = parse_time(data.end)
    duration = end - start

    if duration <= 0:
        raise HTTPException(
            400,
            "El final debe ser posterior al inicio"
        )

    if duration > 180:
        raise HTTPException(
            400,
            "El límite es de 3 minutos"
        )

    ffmpeg = shutil.which("ffmpeg")

    if not ffmpeg:
        raise HTTPException(
            500,
            "FFmpeg no está disponible"
        )

    fd, output_path = tempfile.mkstemp(suffix=".mp4")
    os.close(fd)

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
            _, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout=240
            )
        except asyncio.TimeoutError:
            process.kill()
            await process.communicate()
            raise HTTPException(
                504,
                "El procesamiento tardó demasiado."
            )

        if process.returncode != 0:
            error = stderr.decode(errors="replace")[-1000:]
            raise HTTPException(
                502,
                "Error creando MP4: " + error
            )

        if (
            not os.path.exists(output_path)
            or os.path.getsize(output_path) == 0
        ):
            raise HTTPException(
                502,
                "El MP4 quedó vacío"
            )

        return FileResponse(
            output_path,
            media_type="video/mp4",
            filename="infinitos-clip.mp4",
            background=BackgroundTask(
                lambda: os.path.exists(output_path)
                and os.remove(output_path)
            )
        )

    except HTTPException:
        if os.path.exists(output_path):
            os.remove(output_path)
        raise

    except Exception:
        if os.path.exists(output_path):
            os.remove(output_path)

        raise HTTPException(
            500,
            "Error procesando el fragmento"
        )


# ==========================================
# INTEGRACIÓN GOOGLE GEMINI
# ==========================================

@app.get("/api/test-gemini")
async def test_gemini():
    api_key = os.getenv("GEMINI_API_KEY")

    if not api_key:
        raise HTTPException(
            500,
            "Falta configurar GEMINI_API_KEY en Render"
        )

    endpoint = (
        "https://generativelanguage.googleapis.com/v1beta/"
        "models/gemini-3.5-flash-lite:generateContent"
    )

    payload = {
        "contents": [{
            "parts": [{
                "text": "Responde solamente: GEMINI CONECTADO"
            }]
        }],
        "generationConfig": {
            "temperature": 0,
            "maxOutputTokens": 30
        }
    }

    try:
        async with httpx.AsyncClient(timeout=40) as client:
            response = await client.post(
                endpoint,
                headers={"x-goog-api-key": api_key},
                json=payload
            )

        if response.status_code != 200:
            raise HTTPException(
                response.status_code,
                "Error de Gemini: " + response.text[:500]
            )

        result = response.json()

        answer = (
            result.get("candidates", [{}])[0]
            .get("content", {})
            .get("parts", [{}])[0]
            .get("text", "")
        )

        if not answer:
            raise HTTPException(
                502,
                "Gemini respondió, pero no devolvió texto"
            )

        return {
            "status": "success",
            "message": answer,
            "model": "gemini-3.5-flash-lite"
        }

    except HTTPException:
        raise

    except httpx.TimeoutException:
        raise HTTPException(
            504,
            "Gemini tardó demasiado en responder"
        )

    except httpx.HTTPError:
        raise HTTPException(
            502,
            "No se pudo conectar con Google Gemini"
        )
