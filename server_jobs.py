"""
INFINITOS CLIP DOWNLOADER - trabajos multimedia en segundo plano.
Importa la app existente (incluido el extractor Gosh) y sustituye las
rutas síncronas de creación de clips/descarga HD.

Render Start Command:
uvicorn server_jobs:app --host 0.0.0.0 --port $PORT
"""
import asyncio
import os
import shutil
import tempfile
import time
import uuid

try:
    from gosh_extractor import app
except Exception:
    from server import app

import server as core
from fastapi import HTTPException
from fastapi.responses import FileResponse
from starlette.background import BackgroundTask

media_jobs = {}
job_semaphore = asyncio.Semaphore(2)
JOB_TTL_SECONDS = 6 * 60 * 60


def _cleanup(path):
    try:
        if path and os.path.isfile(path):
            os.remove(path)
    except OSError:
        pass


def _prune_jobs():
    now = time.time()
    for jid, job in list(media_jobs.items()):
        if now - job.get("created_at", now) > JOB_TTL_SECONDS:
            _cleanup(job.get("file_path"))
            media_jobs.pop(jid, None)


async def _run_ffmpeg_with_progress(command, job, duration, timeout):
    """
    Ejecuta FFmpeg leyendo -progress pipe:1.
    FFmpeg entrega out_time_ms en microsegundos; se convierte a porcentaje.
    """
    command = command[:-1] + [
        "-progress", "pipe:1",
        "-stats_period", "1",
        "-nostats",
        command[-1],
    ]
    proc = await asyncio.create_subprocess_exec(
        *command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    deadline = time.monotonic() + timeout
    last_progress_time = time.monotonic()
    last_percent = 15

    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError

            try:
                line = await asyncio.wait_for(proc.stdout.readline(), timeout=min(30, remaining))
            except asyncio.TimeoutError:
                if time.monotonic() >= deadline:
                    raise
                # No se recibió avance durante 30 segundos: no inventamos progreso.
                job.update(
                    message="FFmpeg sigue trabajando; esperando el siguiente avance.",
                    last_progress_check=int(time.time()),
                )
                continue

            if not line:
                break

            text = line.decode("utf-8", errors="replace").strip()
            if text.startswith("out_time_ms="):
                try:
                    elapsed_us = int(text.split("=", 1)[1])
                    if duration and duration > 0 and elapsed_us >= 0:
                        percent = 15 + int(min(1.0, elapsed_us / (duration * 1_000_000)) * 80)
                        percent = max(last_percent, min(95, percent))
                        if percent > last_percent:
                            last_percent = percent
                            last_progress_time = time.monotonic()
                            job.update(
                                progress_percent=percent,
                                message=f"Procesando video con FFmpeg: {percent}%",
                            )
                except (ValueError, ZeroDivisionError):
                    pass
            elif text == "progress=end":
                break

        remaining = max(1, deadline - time.monotonic())
        try:
            await asyncio.wait_for(proc.wait(), timeout=remaining)
        except asyncio.TimeoutError:
            raise

        stderr = await proc.stderr.read()
        if proc.returncode != 0:
            detail = stderr.decode("utf-8", errors="replace")[-700:].strip()
            raise RuntimeError("FFmpeg no pudo crear el MP4: " + (detail or f"código {proc.returncode}"))

    except BaseException:
        if proc.returncode is None:
            proc.kill()
            try:
                await asyncio.wait_for(proc.wait(), timeout=10)
            except Exception:
                pass
        raise


async def _run_job(job_id, kind, url, start=None, duration=None):
    job = media_jobs[job_id]
    output = None

    async with job_semaphore:
        try:
            job.update(
                status="running",
                progress_percent=5,
                message="FFmpeg está preparando el archivo.",
            )

            ffmpeg = shutil.which("ffmpeg")
            if not ffmpeg:
                raise RuntimeError("FFmpeg no está disponible en Render.")

            fd, output = tempfile.mkstemp(prefix="infinitos_", suffix=".mp4")
            os.close(fd)

            if kind == "clip":
                command = [
                    ffmpeg, "-y", "-hide_banner", "-loglevel", "error",
                    "-ss", str(start), "-i", url, "-t", str(duration),
                    "-map", "0:v:0", "-map", "0:a:0?",
                    "-c:v", "libx264", "-preset", "ultrafast", "-crf", "26",
                    "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart",
                    output,
                ]
                timeout = max(600, int(duration * 12))
                progress_duration = duration
                filename = "infinitos-clip.mp4"
            else:
                command = [
                    ffmpeg, "-y", "-hide_banner", "-loglevel", "error",
                    "-i", url, "-map", "0:v:0", "-map", "0:a:0?",
                    "-c", "copy", "-movflags", "+faststart", output,
                ]
                timeout = 14400
                # La duración se consulta al crear el trabajo y se guarda en el job.
                progress_duration = job.get("duration_seconds") or 0
                filename = "infinitos-directo-completo-hd.mp4"

            job.update(
                progress_percent=15,
                message="Procesando video con FFmpeg.",
            )
            await _run_ffmpeg_with_progress(command, job, progress_duration, timeout)

            if not os.path.isfile(output) or os.path.getsize(output) <= 0:
                raise RuntimeError("FFmpeg terminó, pero el MP4 está vacío.")

            job.update(
                status="completed",
                progress_percent=100,
                message="Archivo listo para descargar.",
                file_path=output,
                filename=filename,
                file_size=os.path.getsize(output),
            )
            output = None

        except asyncio.TimeoutError:
            job.update(
                status="failed",
                progress_percent=0,
                message="FFmpeg superó el tiempo máximo de procesamiento. Intenta con un clip más corto o revisa la URL M3U8.",
            )
        except Exception as exc:
            job.update(
                status="failed",
                progress_percent=0,
                message=str(exc)[:500],
            )
        finally:
            _cleanup(output)


def _remove_old_media_routes():
    targets = {("/api/create-clip", "POST"), ("/api/download-full", "POST")}
    kept = []
    for route in app.router.routes:
        methods = getattr(route, "methods", set()) or set()
        if (getattr(route, "path", None), "POST") in targets and "POST" in methods:
            continue
        kept.append(route)
    app.router.routes = kept


_remove_old_media_routes()


@app.post("/api/create-clip")
async def create_clip_background(data: core.ClipRequest):
    url = core.validate_url(data.url)
    start = core.parse_time(data.start)
    end = core.parse_time(data.end)
    duration = end - start

    if duration <= 0:
        raise HTTPException(400, "El final debe ser posterior al inicio.")
    if duration > 180:
        raise HTTPException(400, "El límite es de 3 minutos.")

    _prune_jobs()
    job_id = str(uuid.uuid4())
    media_jobs[job_id] = {
        "task_id": job_id,
        "kind": "clip",
        "status": "queued",
        "progress_percent": 0,
        "message": "Clip en cola.",
        "created_at": time.time(),
        "file_path": None,
        "duration_seconds": duration,
    }
    asyncio.create_task(_run_job(job_id, "clip", url, start, duration))
    return {
        "status": "queued",
        "task_id": job_id,
        "message": "Creación del clip iniciada.",
    }


@app.post("/api/download-full")
async def download_full_background(data: core.PlaylistRequest):
    url = core.validate_url(data.url)
    info = await core.get_playlist_info(url)

    if not info["segments"] or info["duration_seconds"] <= 0:
        raise HTTPException(
            400,
            "No se pudo determinar la duración. La transmisión debe estar finalizada.",
        )
    if info["duration_seconds"] > core.MAX_ANALYSIS_SECONDS:
        raise HTTPException(400, "El límite de descarga completa es de 6 horas.")

    _prune_jobs()
    job_id = str(uuid.uuid4())
    media_jobs[job_id] = {
        "task_id": job_id,
        "kind": "full_hd",
        "status": "queued",
        "progress_percent": 0,
        "message": "Descarga HD en cola.",
        "created_at": time.time(),
        "file_path": None,
        "duration_seconds": info["duration_seconds"],
    }
    asyncio.create_task(_run_job(job_id, "full_hd", url))
    return {
        "status": "queued",
        "task_id": job_id,
        "message": "Descarga HD iniciada.",
    }


@app.get("/api/job-status/{job_id}")
async def media_job_status(job_id: str):
    job = media_jobs.get(job_id)
    if not job:
        raise HTTPException(
            404,
            "No se encontró el trabajo. Puede que Render se haya reiniciado.",
        )
    return {k: v for k, v in job.items() if k != "file_path"}


@app.get("/api/job-download/{job_id}")
async def media_job_download(job_id: str):
    job = media_jobs.get(job_id)
    if not job:
        raise HTTPException(404, "No se encontró el trabajo.")
    if job.get("status") != "completed" or not job.get("file_path"):
        raise HTTPException(409, "El archivo todavía no está listo.")

    path = job["file_path"]
    if not os.path.isfile(path):
        raise HTTPException(410, "El archivo temporal ya no está disponible.")

    job["status"] = "downloaded"
    return FileResponse(
        path,
        media_type="video/mp4",
        filename=job.get("filename", "infinitos-video.mp4"),
        background=BackgroundTask(_cleanup, path),
    )
