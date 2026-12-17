import asyncio
import os
import shutil
import tempfile
import math
import statistics
import array
import sys
import uuid
import base64
import json
import time
from pathlib import Path
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask

app = FastAPI(title="INFINITOS CLIP DOWNLOADER")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://gu8n.github.io"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

ALLOWED_HOSTS = {"gosh.com", "www.gosh.com", "gosh6.app", "video.gosh6.app"}
BLOCK_SECONDS = 900
MAX_ANALYSIS_SECONDS = 21600
MAX_MOMENTS = 10
MAX_PLAYLIST_BYTES = 8 * 1024 * 1024
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
GEMINI_AUDIO_MAX_BYTES = 18 * 1024 * 1024
FRAME_INTERVAL = 15
MAX_FRAMES = 60
FRAME_BATCH_SIZE = 15
GEMINI_TIMEOUT = 180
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
    battle_mode: bool = False


class FullAnalysisRequest(BaseModel):
    url: str
    duration_mode: str = "mixed"
    battle_mode: bool = False


def validate_url(url):
    parsed = urlparse(url.strip())
    if parsed.scheme != "https" or parsed.hostname not in ALLOWED_HOSTS:
        raise HTTPException(400, "URL HTTPS o dominio no permitido")
    if not parsed.path.lower().endswith(".m3u8") and ".m3u8/" not in parsed.path.lower():
        raise HTTPException(400, "Necesitas una URL M3U8 directa")
    return url.strip()


def validate_duration_mode(mode):
    if mode not in {"30", "45", "60", "mixed"}:
        raise HTTPException(400, "Duración no válida")


def parse_time(value):
    try:
        p = value.strip().split(":")
        if len(p) == 3:
            total = int(p[0]) * 3600 + int(p[1]) * 60 + float(p[2])
        elif len(p) == 2:
            total = int(p[0]) * 60 + float(p[1])
        else:
            total = float(value)
        if total < 0:
            raise ValueError()
        return total
    except (ValueError, TypeError):
        raise HTTPException(400, "Tiempo inválido. Usa HH:MM:SS")


def format_time(seconds):
    seconds = max(0, int(seconds))
    return f"{seconds // 3600:02d}:{(seconds % 3600) // 60:02d}:{seconds % 60:02d}"


async def get_playlist_info(url):
    segments, duration, total_bytes = 0, 0.0, 0
    timeout = httpx.Timeout(connect=10, read=20, write=10, pool=10)
    try:
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            async with client.stream("GET", url) as response:
                response.raise_for_status()
                if urlparse(str(response.url)).hostname not in ALLOWED_HOSTS:
                    raise HTTPException(400, "La playlist redirigió a un dominio no permitido")
                first = True
                async for line in response.aiter_lines():
                    total_bytes += len(line.encode("utf-8", errors="ignore")) + 1
                    if total_bytes > MAX_PLAYLIST_BYTES:
                        raise HTTPException(413, "La playlist es demasiado grande")
                    line = line.strip()
                    if not line:
                        continue
                    if first:
                        first = False
                        if not line.startswith("#EXTM3U"):
                            raise HTTPException(400, "Playlist HLS no válida")
                    if line.startswith("#EXTINF:"):
                        try:
                            duration += float(line.split(":", 1)[1].split(",", 1)[0])
                            segments += 1
                        except (ValueError, IndexError):
                            pass
        return {"segments": segments, "duration_seconds": round(duration, 2), "variants": 0}
    except HTTPException:
        raise
    except httpx.TimeoutException:
        raise HTTPException(504, "La playlist tardó demasiado en responder")
    except httpx.HTTPError:
        raise HTTPException(502, "No se pudo acceder a la playlist")


@app.get("/")
def home():
    return {"app": "INFINITOS CLIP DOWNLOADER", "status": "Servidor funcionando"}


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/api/inspect-playlist")
async def inspect_playlist(data: PlaylistRequest):
    info = await get_playlist_info(validate_url(data.url))
    if info["segments"] == 0:
        raise HTTPException(400, "No se encontraron segmentos de video")
    return {"status": "success", "message": "Playlist encontrada", **info}


async def run_process(command, timeout=600):
    process = await asyncio.create_subprocess_exec(
        *command, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    try:
        _, stderr = await asyncio.wait_for(process.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        process.kill()
        await process.communicate()
        raise HTTPException(504, "El procesamiento tardó demasiado")
    if process.returncode != 0:
        raise HTTPException(502, "FFmpeg: " + stderr.decode(errors="replace")[-700:])
    return stderr


async def scan_audio(url, start_seconds, duration=900, on_progress=None):
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        raise HTTPException(500, "FFmpeg no está disponible")
    command = [ffmpeg, "-hide_banner", "-loglevel", "error", "-ss", str(start_seconds),
               "-i", url, "-t", str(duration), "-vn", "-ac", "1", "-ar", "8000",
               "-f", "s16le", "pipe:1"]
    process = await asyncio.create_subprocess_exec(
        *command, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    levels, buf = [], bytearray()
    bytes_per_second = 16000
    last_report = time.monotonic()
    try:
        while True:
            chunk = await process.stdout.read(16000)
            if not chunk:
                break
            buf.extend(chunk)
            while len(buf) >= bytes_per_second:
                raw = buf[:bytes_per_second]
                del buf[:bytes_per_second]
                samples = array.array("h")
                samples.frombytes(raw)
                if sys.byteorder != "little":
                    samples.byteswap()
                if samples:
                    rms = math.sqrt(sum(x*x for x in samples) / len(samples))
                    levels.append(20 * math.log10(max(rms, 1) / 32768))
                if on_progress and time.monotonic() - last_report >= 3:
                    on_progress(min(len(levels), duration))
                    last_report = time.monotonic()
        if len(buf) >= 2:
            samples = array.array("h")
            samples.frombytes(buf[:len(buf) - len(buf) % 2])
            if sys.byteorder != "little":
                samples.byteswap()
            if samples:
                rms = math.sqrt(sum(x*x for x in samples) / len(samples))
                levels.append(20 * math.log10(max(rms, 1) / 32768))
        _, stderr = await asyncio.wait_for(process.communicate(), timeout=30)
        if process.returncode != 0:
            raise HTTPException(502, "FFmpeg no pudo leer el audio: " + stderr.decode(errors="replace")[-500:])
    except BaseException:
        if process.returncode is None:
            process.kill()
            await process.wait()
        raise
    if on_progress:
        on_progress(min(len(levels), duration))
    if not levels:
        raise HTTPException(422, "No se encontró audio analizable en este tramo")
    return levels


def detect_regions(levels):
    if len(levels) < 3:
        return []
    smooth = [statistics.mean(levels[max(0, i-2):min(len(levels), i+3)]) for i in range(len(levels))]
    baseline = statistics.median(smooth)
    mad = statistics.median([abs(x-baseline) for x in smooth])
    threshold = max(-42, baseline + max(3, mad * 1.5))
    active = [x >= threshold for x in smooth]
    regions, start, last = [], None, None
    for i, yes in enumerate(active):
        if yes:
            if start is None:
                start = i
            last = i
        elif start is not None and i-last > 5:
            if last-start+1 >= 2:
                regions.append((start, last))
            start = last = None
    if start is not None and last is not None and last-start+1 >= 2:
        regions.append((start, last))
    out = []
    for a, b in regions:
        vals = smooth[a:b+1]
        peak, avg = max(vals), statistics.mean(vals)
        score = max(0, peak-baseline)*.55 + max(0, avg-baseline)*.30 + 10
        out.append({"start": a, "end": b, "peak": peak, "score": round(score, 1)})
    if not out:
        for a in range(0, max(1, len(smooth)-5), 15):
            vals = smooth[a:min(len(smooth), a+30)]
            if vals:
                score = max(0, statistics.mean(vals)-baseline)*.6 + (statistics.pstdev(vals) if len(vals)>1 else 0)*1.5
                out.append({"start": a, "end": a+len(vals)-1, "peak": max(vals), "score": round(score, 1)})
    return out


def make_moment(region, block_start, duration_mode):
    center = block_start + (region["start"] + region["end"]) // 2
    length = 60 if duration_mode == "mixed" and region["score"] >= 15 else 45 if duration_mode == "mixed" and region["score"] >= 8 else 30 if duration_mode == "mixed" else int(duration_mode)
    start = max(0, center-length//2)
    return {"start": format_time(start), "end": format_time(start+length),
            "duration_seconds": length, "peak_db": round(region["peak"], 1),
            "score": region["score"], "time_seconds": center, "source": "audio"}


def choose_best_moments(items):
    chosen = []
    for item in sorted(items, key=lambda x: x.get("score", 0), reverse=True):
        if all(abs(item["time_seconds"]-old["time_seconds"]) >= 25 for old in chosen):
            chosen.append(item)
        if len(chosen) >= MAX_MOMENTS:
            break
    return sorted(chosen, key=lambda x: x["time_seconds"])


async def extract_video_frames(url, start_seconds, duration):
    """Extrae fotogramas muestreados para análisis visual."""
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        raise RuntimeError("FFmpeg no está disponible para extraer fotogramas")
    folder = tempfile.mkdtemp(prefix="infinitos_frames_")
    pattern = os.path.join(folder, "frame_%03d.jpg")
    command = [ffmpeg, "-y", "-hide_banner", "-loglevel", "error",
               "-ss", str(start_seconds), "-i", url, "-t", str(duration),
               "-vf", f"fps=1/{FRAME_INTERVAL},scale=320:-2",
               "-frames:v", str(MAX_FRAMES), "-q:v", "8", pattern]
    try:
        proc = await asyncio.create_subprocess_exec(
            *command, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE
        )
        try:
            _, err = await asyncio.wait_for(proc.communicate(), timeout=600)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.communicate()
            raise RuntimeError("La extracción de fotogramas tardó demasiado")
        if proc.returncode != 0:
            raise RuntimeError("No se pudieron extraer fotogramas: " + err.decode(errors="replace")[-300:])
        frames = []
        for index, path in enumerate(sorted(Path(folder).glob("frame_*.jpg"))[:MAX_FRAMES]):
            with open(path, "rb") as f:
                frames.append((index * FRAME_INTERVAL, base64.b64encode(f.read()).decode("ascii")))
        return frames
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def parse_gemini_moments(response, duration, source):
    result = response.json()
    answer = result.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "").strip()
    if answer.startswith("```"):
        answer = answer.split("\n", 1)[-1].removesuffix("```").strip()
    parsed = json.loads(answer)
    raw = parsed.get("moments", [])
    if not isinstance(raw, list):
        raise RuntimeError("Formato de respuesta de Gemini no válido")
    moments = []
    for item in raw[:20]:
        if not isinstance(item, dict):
            continue
        try:
            offset = float(item.get("time_seconds"))
            score = int(float(item.get("score", 0)))
        except (TypeError, ValueError):
            continue
        if 0 <= offset < duration and 40 <= score <= 100:
            moments.append({
                "time_seconds": round(offset),
                "category": str(item.get("category", "otro"))[:40],
                "description": str(item.get("description", ""))[:300],
                "quote": str(item.get("quote", ""))[:220],
                "score": score,
                "source": source
            })
    return moments


async def gemini_request(client, endpoint, api_key, parts, max_tokens=2500):
    payload = {
        "contents": [{"parts": parts}],
        "generationConfig": {
            "temperature": 0.1,
            "maxOutputTokens": max_tokens,
            "responseMimeType": "application/json"
        }
    }
    last_error = None
    for attempt in range(3):
        try:
            response = await client.post(
                endpoint, headers={"x-goog-api-key": api_key}, json=payload
            )
            if response.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                await asyncio.sleep(2 * (attempt + 1))
                continue
            if response.status_code != 200:
                raise RuntimeError(f"Gemini HTTP {response.status_code}: {response.text[:350]}")
            return response
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            last_error = exc
            if attempt < 2:
                await asyncio.sleep(2 * (attempt + 1))
        except Exception:
            raise
    raise RuntimeError(f"Gemini no respondió después de 3 intentos: {last_error}")


async def analyze_with_gemini(url, start_seconds, duration=900, on_progress=None, battle_mode=False):
    api_key = os.getenv("GEMINI_API_KEY")
    if not api_key:
        raise RuntimeError("Falta configurar GEMINI_API_KEY en Render")
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        raise RuntimeError("FFmpeg no está disponible para Gemini")
    fd, audio_path = tempfile.mkstemp(suffix=".mp3")
    os.close(fd)
    command = [ffmpeg, "-y", "-hide_banner", "-loglevel", "error", "-ss", str(start_seconds),
               "-i", url, "-t", str(duration), "-vn", "-ac", "1", "-ar", "16000",
               "-b:a", "32k", "-f", "mp3", audio_path]
    try:
        proc = await asyncio.create_subprocess_exec(
            *command, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE
        )
        try:
            _, err = await asyncio.wait_for(proc.communicate(), timeout=600)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.communicate()
            raise RuntimeError("La extracción de audio para Gemini tardó demasiado")
        if proc.returncode != 0 or not os.path.exists(audio_path):
            raise RuntimeError("No se pudo extraer el audio: " + err.decode(errors="replace")[-300:])
        if not 0 < os.path.getsize(audio_path) <= GEMINI_AUDIO_MAX_BYTES:
            raise RuntimeError("El audio está vacío o supera el tamaño permitido")
        with open(audio_path, "rb") as f:
            audio_b64 = base64.b64encode(f.read()).decode("ascii")

        frames = await extract_video_frames(url, start_seconds, duration)
        endpoint = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
        battle_focus = (
            "MODO BATALLAS CON RETO ACTIVADO. Prioriza la secuencia de cada enfrentamiento: "
            "quién lanza el reto, quién responde, si acepta o rechaza, la tensión, contraataques, "
            "reacciones de ambos participantes, bromas y el desenlace. Detecta retos aunque no "
            "pronuncien literalmente la palabra reto, usando el contexto de desafío entre rivales. "
            "Distingue reto_propuesto, reto_aceptado, reto_rechazado y reto_cumplido. Solo marca "
            "reto_cumplido si hay evidencia audible clara de que se realizó; una promesa no cuenta."
            if battle_mode else
            "Detecta momentos virales generales: batallas, retos, reacciones, humor, risas, bailes, "
            "celebraciones, sorpresas y tensión."
        )
        audio_prompt = f"""
Eres un detector experto de clips virales de transmisiones en vivo. Analiza el AUDIO
completo de este bloque de {duration} segundos.
{battle_focus}
No inventes diálogos ni acciones. Conserva frases audibles exactas cuando existan.
Devuelve SOLO JSON: {{"moments":[{{"time_seconds":120,"category":"reto_propuesto|reto_aceptado|reto_rechazado|reto_cumplido|reto|batalla|reaccion|humor|risa|baile|celebracion|sorpresa|tension|otro","description":"evidencia audible y contexto","quote":"frase audible o vacío","score":90}}]}}
time_seconds entre 0 y {duration}. score 0-100. Máximo 10 momentos. Si no hay, moments vacío.
"""
        moments = []
        timeout = httpx.Timeout(GEMINI_TIMEOUT, connect=20)
        async with httpx.AsyncClient(timeout=timeout) as client:
            # Primera petición: el audio completo, sin imágenes adjuntas.
            if on_progress:
                on_progress("audio", 0, len(frames))
            audio_response = await gemini_request(
                client, endpoint, api_key,
                [{"text": audio_prompt}, {"inline_data": {"mime_type": "audio/mpeg", "data": audio_b64}}],
                2500
            )
            moments.extend(parse_gemini_moments(audio_response, duration, "gemini_audio"))

            # Peticiones visuales pequeñas: 15 fotogramas por petición.
            batches = [frames[i:i + FRAME_BATCH_SIZE] for i in range(0, len(frames), FRAME_BATCH_SIZE)]
            for batch_index, batch in enumerate(batches):
                if on_progress:
                    on_progress("visual", batch_index, len(batches))
                visual_focus = (
                    "Identifica a los rivales, sus gestos de desafío, respuestas, reacciones, "
                    "celebraciones, tensión y acciones que indiquen el desarrollo de un reto. "
                    "Relaciona los fotogramas con el contexto del audio. No declares reto_cumplido "
                    "sin evidencia visual directa."
                    if battle_mode else
                    "Detecta reacciones, gestos, celebraciones, bailes, tensión, bromas, interacción "
                    "entre rivales y retos visiblemente realizados."
                )
                visual_prompt = f"""
Analiza estos {len(batch)} fotogramas de una transmisión en vivo. Cada fotograma lleva
su segundo exacto dentro del bloque.
{visual_focus}
No inventes contexto ni acciones. Devuelve SOLO JSON:
{{"moments":[{{"time_seconds":120,"category":"reto_propuesto|reto_aceptado|reto_rechazado|reto_cumplido|reto|batalla|reaccion|humor|risa|baile|celebracion|sorpresa|tension|otro","description":"acción visible y evidencia","quote":"","score":85}}]}}
El time_seconds debe ser uno de los segundos indicados en los fotogramas de este grupo,
entre 0 y {duration}. Máximo 6 momentos. Si no hay evidencia clara, devuelve moments vacío.
"""
                parts = [{"text": visual_prompt}]
                for sec, encoded in batch:
                    parts.append({"text": f"Fotograma correspondiente al segundo {sec} del bloque:"})
                    parts.append({"inline_data": {"mime_type": "image/jpeg", "data": encoded}})
                visual_response = await gemini_request(client, endpoint, api_key, parts, 1800)
                moments.extend(parse_gemini_moments(visual_response, duration, "gemini_visual"))
                if on_progress:
                    on_progress("visual", batch_index + 1, len(batches))

        # Deduplicar detecciones cercanas y conservar la de mayor puntuación.
        deduped = []
        for item in sorted(moments, key=lambda x: x["score"], reverse=True):
            if all(abs(item["time_seconds"] - old["time_seconds"]) >= 18 for old in deduped):
                deduped.append(item)
        return sorted(deduped[:MAX_MOMENTS], key=lambda x: x["time_seconds"]), len(frames)
    finally:
        if os.path.exists(audio_path):
            os.remove(audio_path)


def gemini_moment(item, block_start, mode):
    center = block_start + item["time_seconds"]
    category = str(item.get("category", "otro"))
    priority_categories = {"reto_propuesto", "reto_aceptado", "reto_rechazado", "reto_cumplido",
                           "reto", "batalla", "reaccion", "tension", "celebracion", "humor"}
    score = min(100, item["score"] + (8 if category in priority_categories else 0))
    length = 60 if mode == "mixed" and score >= 80 else 45 if mode == "mixed" and score >= 60 else 30 if mode == "mixed" else int(mode)
    start = max(0, center-length//2)
    return {"start": format_time(start), "end": format_time(start+length),
            "duration_seconds": length, "peak_db": None, "score": score,
            "time_seconds": center, "category": category,
            "description": item["description"], "quote": item["quote"], "source": item["source"]}


async def run_full_analysis(task_id, url, mode, total_seconds, battle_mode=False):
    task = analysis_tasks[task_id]
    total_blocks = math.ceil(total_seconds / BLOCK_SECONDS)
    task.update({"status": "running", "total_blocks": total_blocks, "current_block": 0,
                 "progress_percent": 0, "moments": [], "gemini_moments_found": 0,
                 "frames_analyzed": 0, "gemini_status": "pending", "stage": "starting"})
    candidates, seconds_done = [], 0
    try:
        for block in range(total_blocks):
            block_start = block * BLOCK_SECONDS
            block_duration = min(BLOCK_SECONDS, total_seconds-block_start)
            task["current_block"] = block+1
            task["stage"] = "audio"
            task["message"] = f"Analizando audio: bloque {block+1}/{total_blocks}"

            def progress(done):
                fraction = min(1, done/max(1, block_duration))
                task["progress_percent"] = min(99, round(((block + .7*fraction)/total_blocks)*100))
                task["seconds_analyzed"] = seconds_done + min(int(done), block_duration)
                task["message"] = f"Analizando audio: bloque {block+1}/{total_blocks} ({int(fraction*100)}%)"

            if battle_mode:
                # En modo batalla Gemini analiza el audio directamente; evitamos una segunda
                # lectura completa del mismo bloque solo para medir picos de volumen.
                levels = []
                seconds_done += block_duration
                task["seconds_analyzed"] = seconds_done
                task["progress_percent"] = min(99, round(((block + 0.7) / total_blocks) * 100))
                task["message"] = f"Preparando análisis inteligente de batalla: bloque {block+1}/{total_blocks}"
            else:
                levels = await asyncio.wait_for(scan_audio(url, block_start, block_duration, progress), timeout=900)
                seconds_done += len(levels)
                for region in detect_regions(levels):
                    candidates.append(make_moment(region, block_start, mode))

            task["stage"] = "gemini_audio"
            task["message"] = f"Gemini analiza el audio del bloque {block+1}/{total_blocks}"
            def gemini_progress(stage, done, total):
                if stage == "audio":
                    task["stage"] = "gemini_audio"
                    task["message"] = f"Gemini analiza audio: bloque {block+1}/{total_blocks}"
                else:
                    task["stage"] = "gemini_visual"
                    task["message"] = f"Gemini analiza fotogramas {done}/{total}: bloque {block+1}/{total_blocks}"
                task["progress_percent"] = min(99, round(((block + .7 + .3 * (done / max(1, total)))/total_blocks)*100))
            try:
                items, frame_count = await analyze_with_gemini(
                    url, block_start, block_duration, gemini_progress, battle_mode
                )
                if battle_mode:
                    allowed = {"reto_propuesto", "reto_aceptado", "reto_rechazado", "reto_cumplido",
                               "reto", "batalla", "reaccion", "tension", "celebracion", "humor", "risa"}
                    items = [x for x in items if x.get("category") in allowed]
                candidates.extend(gemini_moment(x, block_start, mode) for x in items)
                task["gemini_moments_found"] += len(items)
                task["frames_analyzed"] += frame_count
                task["gemini_status"] = "active"
                task.pop("gemini_message", None)
            except Exception as err:
                task["gemini_status"] = "partial"
                task["gemini_message"] = str(err)[:400]
            task["moments"] = choose_best_moments(candidates.copy())
            task["moments_found"] = len(task["moments"])
            task["seconds_analyzed"] = seconds_done
            task["progress_percent"] = round((block+1)/total_blocks*100)
            task["stage"] = "block_done"
            task["message"] = f"Bloque {block+1}/{total_blocks} terminado"
        task["moments"] = choose_best_moments(candidates)
        task["moments_found"] = len(task["moments"])
        task["status"] = "completed"
        task["stage"] = "completed"
        task["progress_percent"] = 100
        task["message"] = "Análisis multimodal terminado: audio y fotogramas con Gemini" if task["gemini_status"] == "active" else "Análisis terminado; Gemini tuvo errores en algunos bloques"
    except asyncio.CancelledError:
        task.update({"status": "cancelled", "message": "Análisis cancelado"})
        raise
    except Exception as err:
        task.update({"status": "failed", "stage": "failed", "message": str(err)[:500]})


@app.post("/api/start-full-analysis")
async def start_full_analysis(data: FullAnalysisRequest):
    url = validate_url(data.url)
    validate_duration_mode(data.duration_mode)
    info = await get_playlist_info(url)
    total = info["duration_seconds"]
    if info["segments"] == 0 or total <= 0:
        raise HTTPException(400, "No se pudo determinar la duración de la transmisión")
    if total > MAX_ANALYSIS_SECONDS:
        raise HTTPException(400, "La transmisión supera el límite de análisis de 6 horas")
    task_id = str(uuid.uuid4())
    analysis_tasks[task_id] = {"task_id": task_id, "status": "queued", "message": "Preparando análisis",
        "current_block": 0, "total_blocks": math.ceil(total/BLOCK_SECONDS), "progress_percent": 0,
        "total_seconds": total, "seconds_analyzed": 0, "moments_found": 0,
        "gemini_moments_found": 0, "frames_analyzed": 0, "gemini_status": "pending",
        "stage": "queued", "moments": []}
    asyncio.create_task(run_full_analysis(task_id, url, data.duration_mode, total, data.battle_mode))
    return {"status": "success", "message": "Análisis completo iniciado", "task_id": task_id,
            "total_seconds": total, "total_blocks": math.ceil(total/BLOCK_SECONDS)}


@app.get("/api/analysis-status/{task_id}")
async def get_analysis_status(task_id: str):
    task = analysis_tasks.get(task_id)
    if not task:
        raise HTTPException(404, "No se encontró el análisis. Puede que el servidor se haya reiniciado.")
    return task


@app.post("/api/detect-moments")
async def detect_moments(data: DetectRequest):
    url = validate_url(data.url)
    if data.start_seconds > 86400:
        raise HTTPException(400, "El inicio supera el límite permitido")
    validate_duration_mode(data.duration_mode)
    if data.battle_mode:
        playlist_info = await get_playlist_info(url)
        analysis_duration = min(900, max(0, playlist_info["duration_seconds"] - data.start_seconds))
        if analysis_duration <= 0:
            raise HTTPException(400, "El inicio está fuera de la transmisión")
        levels = []
    else:
        levels = await asyncio.wait_for(scan_audio(url, data.start_seconds, 900), timeout=900)
        analysis_duration = min(900, len(levels))
    moments = [] if data.battle_mode else [
        make_moment(x, data.start_seconds, data.duration_mode) for x in detect_regions(levels)
    ]
    gemini_status, message, frame_count = "active", "", 0
    try:
        items, frame_count = await analyze_with_gemini(
            url, data.start_seconds, analysis_duration, battle_mode=data.battle_mode
        )
        if data.battle_mode:
            allowed = {"reto_propuesto", "reto_aceptado", "reto_rechazado", "reto_cumplido",
                       "reto", "batalla", "reaccion", "tension", "celebracion", "humor", "risa"}
            items = [x for x in items if x.get("category") in allowed]
        moments.extend(gemini_moment(x, data.start_seconds, data.duration_mode) for x in items)
    except Exception as err:
        gemini_status, message = "unavailable", str(err)[:400]
    moments = choose_best_moments(moments)
    return {"status": "success", "message": "Análisis multimodal terminado" if gemini_status == "active" else "Análisis de actividad terminado",
        "seconds_analyzed": (analysis_duration if data.battle_mode else len(levels)), "baseline_db": (round(statistics.median(levels), 1) if levels else None),
        "moments_found": len(moments), "moments": moments, "gemini_status": gemini_status,
        "gemini_message": message, "frames_analyzed": frame_count,
        "note": "Se combinan audio y fotogramas con Gemini. Los tiempos son aproximados." if gemini_status == "active" else "El detector de audio funcionó, pero Gemini no pudo analizar este tramo."}


@app.post("/api/create-clip")
async def create_clip(data: ClipRequest):
    url = validate_url(data.url)
    start, end = parse_time(data.start), parse_time(data.end)
    duration = end-start
    if duration <= 0:
        raise HTTPException(400, "El final debe ser posterior al inicio")
    if duration > 180:
        raise HTTPException(400, "El límite es de 3 minutos")
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        raise HTTPException(500, "FFmpeg no está disponible")
    fd, output = tempfile.mkstemp(suffix=".mp4")
    os.close(fd)
    command = [ffmpeg, "-y", "-hide_banner", "-loglevel", "error", "-ss", str(start),
        "-i", url, "-t", str(duration), "-map", "0:v:0", "-map", "0:a:0?",
        "-c:v", "libx264", "-preset", "ultrafast", "-crf", "26", "-c:a", "aac",
        "-b:a", "128k", "-movflags", "+faststart", output]
    try:
        await run_process(command, timeout=240)
        if not os.path.exists(output) or os.path.getsize(output) == 0:
            raise HTTPException(502, "El MP4 quedó vacío")
        return FileResponse(output, media_type="video/mp4", filename="infinitos-clip.mp4",
            background=BackgroundTask(lambda: os.path.exists(output) and os.remove(output)))
    except Exception:
        if os.path.exists(output):
            os.remove(output)
        raise


@app.get("/api/test-gemini")
async def test_gemini():
    key = os.getenv("GEMINI_API_KEY")
    if not key:
        raise HTTPException(500, "Falta configurar GEMINI_API_KEY en Render")
    endpoint = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    payload = {"contents": [{"parts": [{"text": "Responde solamente: GEMINI CONECTADO"}]}],
               "generationConfig": {"temperature": 0, "maxOutputTokens": 30}}
    try:
        async with httpx.AsyncClient(timeout=40) as client:
            response = await client.post(endpoint, headers={"x-goog-api-key": key}, json=payload)
        if response.status_code != 200:
            raise HTTPException(response.status_code, "Error de Gemini: " + response.text[:500])
        result = response.json()
        answer = result.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
        if not answer:
            raise HTTPException(502, "Gemini respondió, pero no devolvió texto")
        return {"status": "success", "message": answer, "model": GEMINI_MODEL}
    except HTTPException:
        raise
    except httpx.TimeoutException:
        raise HTTPException(504, "Gemini tardó demasiado en responder")
    except httpx.HTTPError:
        raise HTTPException(502, "No se pudo conectar con Google Gemini")
