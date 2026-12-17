import asyncio, os, shutil, tempfile, math, statistics, array, sys, uuid, base64, json, time
from pathlib import Path
from urllib.parse import urlparse
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask

app = FastAPI(title="INFINITOS CLIP DOWNLOADER")
app.add_middleware(CORSMiddleware, allow_origins=["https://gu8n.github.io"], allow_credentials=False, allow_methods=["*"], allow_headers=["*"])
ALLOWED_HOSTS={"gosh.com","www.gosh.com","gosh6.app","video.gosh6.app"}
BLOCK_SECONDS=900
MAX_ANALYSIS_SECONDS=21600
MAX_MOMENTS=10
MAX_PLAYLIST_BYTES=8*1024*1024
GEMINI_MODEL=os.getenv("GEMINI_MODEL","gemini-3.5-flash-lite")
GEMINI_TIMEOUT=120
AUDIO_CHUNK_SECONDS=180
FRAME_INTERVAL=30
MAX_FRAMES=30
FRAME_BATCH_SIZE=10
analysis_tasks={}

class PlaylistRequest(BaseModel): url:str
class ClipRequest(BaseModel): url:str; start:str; end:str
class DetectRequest(BaseModel):
    url:str; start_seconds:int=Field(default=0,ge=0); duration_mode:str="mixed"; battle_mode:bool=False
class FullAnalysisRequest(BaseModel): url:str; duration_mode:str="mixed"; battle_mode:bool=False

def validate_url(url):
    p=urlparse(url.strip())
    if p.scheme!="https" or p.hostname not in ALLOWED_HOSTS: raise HTTPException(400,"URL HTTPS o dominio no permitido")
    if not p.path.lower().endswith(".m3u8") and ".m3u8/" not in p.path.lower(): raise HTTPException(400,"Necesitas una URL M3U8 directa")
    return url.strip()
def validate_duration_mode(mode):
    if mode not in {"30","45","60","mixed"}: raise HTTPException(400,"Duración no válida")
def parse_time(v):
    try:
        p=v.strip().split(":")
        n=int(p[0])*3600+int(p[1])*60+float(p[2]) if len(p)==3 else int(p[0])*60+float(p[1]) if len(p)==2 else float(v)
        if n<0: raise ValueError()
        return n
    except Exception: raise HTTPException(400,"Tiempo inválido. Usa HH:MM:SS")
def format_time(s):
    s=max(0,int(s)); return f"{s//3600:02d}:{(s%3600)//60:02d}:{s%60:02d}"

async def get_playlist_info(url):
    segments=0; duration=0.; total=0
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(connect=10,read=20,write=10,pool=10),follow_redirects=True) as c:
            async with c.stream("GET",url) as r:
                r.raise_for_status()
                if urlparse(str(r.url)).hostname not in ALLOWED_HOSTS: raise HTTPException(400,"La playlist redirigió a un dominio no permitido")
                first=True
                async for line in r.aiter_lines():
                    total+=len(line.encode())+1
                    if total>MAX_PLAYLIST_BYTES: raise HTTPException(413,"La playlist es demasiado grande")
                    line=line.strip()
                    if not line: continue
                    if first:
                        first=False
                        if not line.startswith("#EXTM3U"): raise HTTPException(400,"Playlist HLS no válida")
                    if line.startswith("#EXTINF:"):
                        try: duration+=float(line.split(":",1)[1].split(",",1)[0]); segments+=1
                        except Exception: pass
        return {"segments":segments,"duration_seconds":round(duration,2),"variants":0}
    except HTTPException: raise
    except httpx.TimeoutException: raise HTTPException(504,"La playlist tardó demasiado en responder")
    except httpx.HTTPError: raise HTTPException(502,"No se pudo acceder a la playlist")

@app.get("/")
def home(): return {"app":"INFINITOS CLIP DOWNLOADER","status":"Servidor funcionando"}
@app.get("/health")
def health(): return {"status":"ok"}
@app.post("/api/inspect-playlist")
async def inspect_playlist(data:PlaylistRequest):
    info=await get_playlist_info(validate_url(data.url))
    if not info["segments"]: raise HTTPException(400,"No se encontraron segmentos de video")
    return {"status":"success","message":"Playlist encontrada",**info}

async def run_process(command,timeout=600):
    p=await asyncio.create_subprocess_exec(*command,stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE)
    try: _,err=await asyncio.wait_for(p.communicate(),timeout)
    except asyncio.TimeoutError:
        p.kill(); await p.communicate(); raise HTTPException(504,"El procesamiento tardó demasiado")
    if p.returncode: raise HTTPException(502,"FFmpeg: "+err.decode(errors="replace")[-700:])
    return err

async def scan_audio(url,start,duration=900,on_progress=None):
    ff=shutil.which("ffmpeg")
    if not ff: raise HTTPException(500,"FFmpeg no está disponible")
    cmd=[ff,"-hide_banner","-loglevel","error","-ss",str(start),"-i",url,"-t",str(duration),"-vn","-ac","1","-ar","8000","-f","s16le","pipe:1"]
    p=await asyncio.create_subprocess_exec(*cmd,stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE)
    levels=[]; buf=bytearray(); last=time.monotonic()
    try:
        while True:
            chunk=await p.stdout.read(16000)
            if not chunk: break
            buf.extend(chunk)
            while len(buf)>=16000:
                raw=buf[:16000]; del buf[:16000]; a=array.array('h'); a.frombytes(raw)
                if sys.byteorder!="little": a.byteswap()
                if a:
                    rms=math.sqrt(sum(x*x for x in a)/len(a)); levels.append(20*math.log10(max(rms,1)/32768))
                if on_progress and time.monotonic()-last>3: on_progress(min(len(levels),duration)); last=time.monotonic()
        if len(buf)>=2:
            a=array.array('h'); a.frombytes(buf[:len(buf)-len(buf)%2])
            if sys.byteorder!="little": a.byteswap()
            if a:
                rms=math.sqrt(sum(x*x for x in a)/len(a)); levels.append(20*math.log10(max(rms,1)/32768))
        _,err=await asyncio.wait_for(p.communicate(),30)
        if p.returncode: raise HTTPException(502,"FFmpeg no pudo leer el audio: "+err.decode(errors="replace")[-500:])
    except BaseException:
        if p.returncode is None: p.kill(); await p.wait()
        raise
    if not levels: raise HTTPException(422,"No se encontró audio analizable en este tramo")
    if on_progress: on_progress(min(len(levels),duration))
    return levels

def detect_regions(levels):
    if len(levels)<3:return []
    smooth=[statistics.mean(levels[max(0,i-2):min(len(levels),i+3)]) for i in range(len(levels))]
    base=statistics.median(smooth); mad=statistics.median([abs(x-base) for x in smooth]); threshold=max(-42,base+max(3,mad*1.5))
    active=[x>=threshold for x in smooth]; regs=[]; start=last=None
    for i,yes in enumerate(active):
        if yes:
            if start is None:start=i
            last=i
        elif start is not None and i-last>5:
            if last-start+1>=2: regs.append((start,last))
            start=last=None
    if start is not None and last is not None and last-start+1>=2:regs.append((start,last))
    out=[]
    for a,b in regs:
        vals=smooth[a:b+1]; peak=max(vals); avg=statistics.mean(vals); score=max(0,peak-base)*.55+max(0,avg-base)*.30+10
        out.append({"start":a,"end":b,"peak":peak,"score":round(score,1)})
    return out

def make_moment(r,block_start,mode):
    center=block_start+(r["start"]+r["end"])//2; length=60 if mode=="mixed" and r["score"]>=15 else 45 if mode=="mixed" and r["score"]>=8 else 30 if mode=="mixed" else int(mode); start=max(0,center-length//2)
    return {"start":format_time(start),"end":format_time(start+length),"duration_seconds":length,"peak_db":round(r["peak"],1),"score":r["score"],"time_seconds":center,"source":"audio"}
def choose_best_moments(items):
    chosen=[]
    for x in sorted(items,key=lambda z:z.get("score",0),reverse=True):
        if all(abs(x["time_seconds"]-y["time_seconds"])>=25 for y in chosen):chosen.append(x)
        if len(chosen)>=MAX_MOMENTS:break
    return sorted(chosen,key=lambda x:x["time_seconds"])

async def extract_frames(url,start,duration):
    ff=shutil.which("ffmpeg")
    if not ff:raise RuntimeError("FFmpeg no está disponible para extraer fotogramas")
    folder=tempfile.mkdtemp(prefix="infinitos_frames_"); pattern=os.path.join(folder,"f_%03d.jpg")
    cmd=[ff,"-y","-hide_banner","-loglevel","error","-ss",str(start),"-i",url,"-t",str(duration),"-vf",f"fps=1/{FRAME_INTERVAL},scale=320:-2","-frames:v",str(MAX_FRAMES),"-q:v","8",pattern]
    try:
        p=await asyncio.create_subprocess_exec(*cmd,stdout=asyncio.subprocess.DEVNULL,stderr=asyncio.subprocess.PIPE)
        try:_,err=await asyncio.wait_for(p.communicate(),timeout=240)
        except asyncio.TimeoutError:p.kill();await p.communicate();raise RuntimeError("Extracción de fotogramas superó 4 minutos")
        if p.returncode:raise RuntimeError("No se pudieron extraer fotogramas: "+err.decode(errors="replace")[-300:])
        frames=[]
        for i,path in enumerate(sorted(Path(folder).glob("f_*.jpg"))[:MAX_FRAMES]):
            with open(path,"rb") as f:frames.append((i*FRAME_INTERVAL,base64.b64encode(f.read()).decode()))
        return frames
    finally:shutil.rmtree(folder,ignore_errors=True)

def parse_moments(resp,duration,source):
    data=resp.json(); txt=data.get("candidates",[{}])[0].get("content",{}).get("parts",[{}])[0].get("text","").strip()
    if txt.startswith("```"):txt=txt.split("\n",1)[-1].removesuffix("```").strip()
    obj=json.loads(txt); raw=obj.get("moments",[])
    if not isinstance(raw,list):raise RuntimeError("Respuesta de Gemini no válida")
    out=[]
    for it in raw[:20]:
        try:t=float(it.get("time_seconds"));score=int(float(it.get("score",0)))
        except Exception:continue
        if 0<=t<duration and 40<=score<=100:
            out.append({"time_seconds":round(t),"category":str(it.get("category","otro"))[:40],"description":str(it.get("description",""))[:300],"quote":str(it.get("quote",""))[:220],"score":score,"source":source})
    return out

async def gemini_call(client,endpoint,key,parts,tokens=1600):
    payload={"contents":[{"parts":parts}],"generationConfig":{"temperature":0.1,"maxOutputTokens":tokens,"responseMimeType":"application/json"}}
    last=None
    for attempt in range(3):
        try:
            r=await client.post(endpoint,headers={"x-goog-api-key":key},json=payload)
            if r.status_code in (429,500,502,503,504) and attempt<2:await asyncio.sleep(2*(attempt+1));continue
            if r.status_code!=200:raise RuntimeError(f"Gemini HTTP {r.status_code}: {r.text[:300]}")
            return r
        except (httpx.TimeoutException,httpx.TransportError) as e:
            last=e
            if attempt<2:await asyncio.sleep(2*(attempt+1))
    raise RuntimeError(f"Gemini no respondió tras 3 intentos: {last}")

async def analyze_with_gemini(url,start,duration=900,on_progress=None,battle_mode=False):
    key=os.getenv("GEMINI_API_KEY")
    if not key:raise RuntimeError("Falta configurar GEMINI_API_KEY en Render")
    ff=shutil.which("ffmpeg")
    if not ff:raise RuntimeError("FFmpeg no está disponible")
    endpoint=f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    focus=("Prioriza batallas y retos: reto propuesto, aceptado, rechazado, enfrentamiento, tensión, contraataques, reacciones y desenlace. Solo llama reto_cumplido si hay evidencia clara; una promesa no cuenta." if battle_mode else "Detecta momentos virales: batallas, retos, reacciones, humor, risas, bailes, celebraciones, sorpresas y tensión.")
    found=[]; audio_chunks=math.ceil(duration/AUDIO_CHUNK_SECONDS)
    timeout=httpx.Timeout(GEMINI_TIMEOUT,connect=20)
    async with httpx.AsyncClient(timeout=timeout) as client:
        for idx in range(audio_chunks):
            offset=idx*AUDIO_CHUNK_SECONDS; length=min(AUDIO_CHUNK_SECONDS,duration-offset)
            fd,path=tempfile.mkstemp(suffix=".mp3");os.close(fd)
            try:
                cmd=[ff,"-y","-hide_banner","-loglevel","error","-ss",str(start+offset),"-i",url,"-t",str(length),"-vn","-ac","1","-ar","16000","-b:a","32k",path]
                p=await asyncio.create_subprocess_exec(*cmd,stdout=asyncio.subprocess.DEVNULL,stderr=asyncio.subprocess.PIPE)
                try:_,err=await asyncio.wait_for(p.communicate(),timeout=180)
                except asyncio.TimeoutError:p.kill();await p.communicate();raise RuntimeError(f"Extracción de audio detenida en tramo {idx+1}/{audio_chunks}")
                if p.returncode or not os.path.exists(path) or os.path.getsize(path)==0:raise RuntimeError("No se pudo extraer audio: "+err.decode(errors="replace")[-250:])
                if os.path.getsize(path)>18*1024*1024:raise RuntimeError("El tramo de audio supera el tamaño permitido")
                with open(path,"rb") as f:encoded=base64.b64encode(f.read()).decode()
                prompt=f"Analiza este fragmento de audio de una transmisión en vivo. {focus} No inventes frases. Devuelve SOLO JSON: {{\"moments\":[{{\"time_seconds\":35,\"category\":\"reto_propuesto|reto_aceptado|reto_rechazado|reto_cumplido|batalla|reaccion|humor|risa|tension|otro\",\"description\":\"evidencia\",\"quote\":\"frase exacta o vacío\",\"score\":85}}]}}. time_seconds debe estar entre 0 y {length}; máximo 5 momentos; si no hay, lista vacía."
                if on_progress:on_progress("audio",idx+1,audio_chunks)
                response=await gemini_call(client,endpoint,key,[{"text":prompt},{"inline_data":{"mime_type":"audio/mpeg","data":encoded}}],1200)
                local_items=parse_moments(response,length,"gemini_audio")
                for item in local_items:item["time_seconds"]+=offset
                found.extend(local_items)
            finally:
                if os.path.exists(path):os.remove(path)
        if on_progress:on_progress("frames",0,1)
        frames=await extract_frames(url,start,duration)
        batches=[frames[i:i+FRAME_BATCH_SIZE] for i in range(0,len(frames),FRAME_BATCH_SIZE)]
        for bi,batch in enumerate(batches):
            if on_progress:on_progress("visual",bi,len(batches))
            vf="Enfócate en retos, enfrentamientos, gestos, reacciones y celebraciones." if battle_mode else "Detecta gestos, reacciones, bailes, celebraciones y tensión."
            prompt=f"Analiza estos fotogramas de un directo. {vf} Usa solo evidencia visible. Devuelve SOLO JSON: {{\"moments\":[{{\"time_seconds\":30,\"category\":\"batalla|reaccion|reto|tension|celebracion|otro\",\"description\":\"acción visible\",\"quote\":\"\",\"score\":80}}]}}. Usa segundos de los fotogramas de este grupo; máximo 4."
            parts=[{"text":prompt}]
            for sec,enc in batch:parts.extend([{"text":f"Fotograma en segundo {sec} del bloque"},{"inline_data":{"mime_type":"image/jpeg","data":enc}}])
            resp=await gemini_call(client,endpoint,key,parts,1200)
            found.extend(parse_moments(resp,duration,"gemini_visual"))
            if on_progress:on_progress("visual",bi+1,len(batches))
        dedup=[]
        for x in sorted(found,key=lambda z:z["score"],reverse=True):
            if all(abs(x["time_seconds"]-y["time_seconds"])>=18 for y in dedup):dedup.append(x)
        return sorted(dedup[:MAX_MOMENTS],key=lambda z:z["time_seconds"]),len(frames)

def gemini_moment(x,block_start,mode):
    center=block_start+x["time_seconds"];cat=x.get("category","otro");priority={"reto_propuesto","reto_aceptado","reto_rechazado","reto_cumplido","reto","batalla","reaccion","tension","celebracion","humor"};score=min(100,x["score"]+(8 if cat in priority else 0));length=60 if mode=="mixed" and score>=80 else 45 if mode=="mixed" and score>=60 else 30 if mode=="mixed" else int(mode);s=max(0,center-length//2)
    return {"start":format_time(s),"end":format_time(s+length),"duration_seconds":length,"peak_db":None,"score":score,"time_seconds":center,"category":cat,"description":x["description"],"quote":x["quote"],"source":x["source"]}

async def run_full_analysis(task_id,url,mode,total,battle_mode=False):
    task=analysis_tasks[task_id];blocks=math.ceil(total/BLOCK_SECONDS);task.update({"status":"running","total_blocks":blocks,"current_block":0,"progress_percent":0,"moments":[],"gemini_moments_found":0,"frames_analyzed":0,"gemini_status":"pending","stage":"starting"});candidates=[];seconds_done=0
    try:
        for block in range(blocks):
            bs=block*BLOCK_SECONDS;dur=min(BLOCK_SECONDS,total-bs);task["current_block"]=block+1;task["stage"]="audio";task["message"]=f"Preparando bloque {block+1}/{blocks}"
            if not battle_mode:
                def scan_progress(done):
                    frac=min(1,done/max(1,dur));task["seconds_analyzed"]=seconds_done+int(done);task["progress_percent"]=min(99,round(((block+.2*frac)/blocks)*100));task["message"]=f"Analizando audio: bloque {block+1}/{blocks} ({int(frac*100)}%)"
                levels=await asyncio.wait_for(scan_audio(url,bs,dur,scan_progress),timeout=900);seconds_done+=len(levels)
                candidates.extend(make_moment(r,bs,mode) for r in detect_regions(levels))
            else:seconds_done+=dur;task["seconds_analyzed"]=seconds_done
            task["stage"]="gemini_audio";task["message"]=f"Gemini prepara audio por tramos: bloque {block+1}/{blocks}"
            def gp(stage,done,n):
                if stage=="audio":
                    task["stage"]="gemini_audio";task["message"]=f"Gemini analiza audio {done}/{n}: bloque {block+1}/{blocks}"
                    frac=.2+.55*(done/max(1,n))
                elif stage=="frames":task["stage"]="gemini_frames";task["message"]=f"Extrayendo fotogramas: bloque {block+1}/{blocks}";frac=.78
                else:
                    task["stage"]="gemini_visual";task["message"]=f"Gemini analiza fotogramas {done}/{n}: bloque {block+1}/{blocks}";frac=.78+.2*(done/max(1,n))
                task["progress_percent"]=min(99,round(((block+frac)/blocks)*100))
            try:
                items,nframes=await analyze_with_gemini(url,bs,dur,gp,battle_mode)
                if battle_mode:
                    allowed={"reto_propuesto","reto_aceptado","reto_rechazado","reto_cumplido","reto","batalla","reaccion","tension","celebracion","humor","risa"};items=[x for x in items if x.get("category") in allowed]
                candidates.extend(gemini_moment(x,bs,mode) for x in items);task["gemini_moments_found"]+=len(items);task["frames_analyzed"]+=nframes;task["gemini_status"]="active";task.pop("gemini_message",None)
            except Exception as e:task["gemini_status"]="partial";task["gemini_message"]=str(e)[:400]
            task["moments"]=choose_best_moments(candidates.copy());task["moments_found"]=len(task["moments"]);task["seconds_analyzed"]=seconds_done;task["progress_percent"]=round((block+1)/blocks*100);task["stage"]="block_done";task["message"]=f"Bloque {block+1}/{blocks} terminado"
        task["moments"]=choose_best_moments(candidates);task["moments_found"]=len(task["moments"]);task.update({"status":"completed","stage":"completed","progress_percent":100,"message":"Análisis multimodal terminado" if task["gemini_status"]=="active" else "Análisis terminado; Gemini tuvo errores en algunos bloques"})
    except asyncio.CancelledError:task.update({"status":"cancelled","message":"Análisis cancelado"});raise
    except Exception as e:task.update({"status":"failed","stage":"failed","message":str(e)[:500]})

@app.post("/api/start-full-analysis")
async def start_full_analysis(data:FullAnalysisRequest):
    url=validate_url(data.url);validate_duration_mode(data.duration_mode);info=await get_playlist_info(url);total=info["duration_seconds"]
    if not info["segments"] or total<=0:raise HTTPException(400,"No se pudo determinar la duración de la transmisión")
    if total>MAX_ANALYSIS_SECONDS:raise HTTPException(400,"La transmisión supera el límite de análisis de 6 horas")
    tid=str(uuid.uuid4());blocks=math.ceil(total/BLOCK_SECONDS);analysis_tasks[tid]={"task_id":tid,"status":"queued","message":"Preparando análisis","current_block":0,"total_blocks":blocks,"progress_percent":0,"total_seconds":total,"seconds_analyzed":0,"moments_found":0,"gemini_moments_found":0,"frames_analyzed":0,"gemini_status":"pending","stage":"queued","moments":[]};asyncio.create_task(run_full_analysis(tid,url,data.duration_mode,total,data.battle_mode));return {"status":"success","message":"Análisis completo iniciado","task_id":tid,"total_seconds":total,"total_blocks":blocks}
@app.get("/api/analysis-status/{task_id}")
async def get_analysis_status(task_id:str):
    task=analysis_tasks.get(task_id)
    if not task:raise HTTPException(404,"No se encontró el análisis. Puede que el servidor se haya reiniciado.")
    return task
@app.post("/api/detect-moments")
async def detect_moments(data:DetectRequest):
    url=validate_url(data.url);validate_duration_mode(data.duration_mode)
    if data.start_seconds>86400:raise HTTPException(400,"El inicio supera el límite permitido")
    info=await get_playlist_info(url);duration=min(900,max(0,info["duration_seconds"]-data.start_seconds))
    if duration<=0:raise HTTPException(400,"El inicio está fuera de la transmisión")
    levels=[] if data.battle_mode else await asyncio.wait_for(scan_audio(url,data.start_seconds,duration),timeout=900)
    moments=[] if data.battle_mode else [make_moment(x,data.start_seconds,data.duration_mode) for x in detect_regions(levels)];status="active";message="";frames=0
    try:
        items,frames=await analyze_with_gemini(url,data.start_seconds,duration,battle_mode=data.battle_mode)
        if data.battle_mode:
            allowed={"reto_propuesto","reto_aceptado","reto_rechazado","reto_cumplido","reto","batalla","reaccion","tension","celebracion","humor","risa"};items=[x for x in items if x.get("category") in allowed]
        moments.extend(gemini_moment(x,data.start_seconds,data.duration_mode) for x in items)
    except Exception as e:status="unavailable";message=str(e)[:400]
    moments=choose_best_moments(moments);return {"status":"success","message":"Análisis multimodal terminado" if status=="active" else "Análisis de actividad terminado","seconds_analyzed":duration if data.battle_mode else len(levels),"baseline_db":round(statistics.median(levels),1) if levels else None,"moments_found":len(moments),"moments":moments,"gemini_status":status,"gemini_message":message,"frames_analyzed":frames,"note":"Se combinan audio y fotogramas con Gemini." if status=="active" else "Gemini no pudo analizar este tramo."}

@app.post("/api/download-full")
async def download_full(data:PlaylistRequest):
    url=validate_url(data.url)
    info=await get_playlist_info(url)
    total=info["duration_seconds"]
    if not info["segments"] or total<=0:
        raise HTTPException(400,"La transmisión no parece finalizada o no tiene duración disponible")
    if total>21600:
        raise HTTPException(400,"El límite de descarga completa es de 6 horas")
    ff=shutil.which("ffmpeg")
    if not ff:
        raise HTTPException(500,"FFmpeg no está disponible")
    fd,out=tempfile.mkstemp(suffix=".mp4");os.close(fd)
    cmd=[ff,"-y","-hide_banner","-loglevel","error","-i",url,"-map","0:v:0","-map","0:a:0?","-c","copy","-movflags","+faststart",out]
    try:
        await run_process(cmd,14400)
        if not os.path.exists(out) or not os.path.getsize(out):
            raise HTTPException(502,"El MP4 quedó vacío")
        return FileResponse(out,media_type="video/mp4",filename="infinitos-directo-completo-hd.mp4",background=BackgroundTask(lambda:os.path.exists(out) and os.remove(out)))
    except Exception:
        if os.path.exists(out):os.remove(out)
        raise

@app.post("/api/create-clip")
async def create_clip(data:ClipRequest):
    url=validate_url(data.url);start=parse_time(data.start);end=parse_time(data.end);duration=end-start
    if duration<=0:raise HTTPException(400,"El final debe ser posterior al inicio")
    if duration>180:raise HTTPException(400,"El límite es de 3 minutos")
    ff=shutil.which("ffmpeg")
    if not ff:raise HTTPException(500,"FFmpeg no está disponible")
    fd,out=tempfile.mkstemp(suffix=".mp4");os.close(fd);cmd=[ff,"-y","-hide_banner","-loglevel","error","-ss",str(start),"-i",url,"-t",str(duration),"-map","0:v:0","-map","0:a:0?","-c:v","libx264","-preset","ultrafast","-crf","26","-c:a","aac","-b:a","128k","-movflags","+faststart",out]
    try:
        await run_process(cmd,240)
        if not os.path.exists(out) or not os.path.getsize(out):raise HTTPException(502,"El MP4 quedó vacío")
        return FileResponse(out,media_type="video/mp4",filename="infinitos-clip.mp4",background=BackgroundTask(lambda:os.path.exists(out) and os.remove(out)))
    except Exception:
        if os.path.exists(out):os.remove(out)
        raise
@app.get("/api/test-gemini")
async def test_gemini():
    key=os.getenv("GEMINI_API_KEY")
    if not key:raise HTTPException(500,"Falta configurar GEMINI_API_KEY en Render")
    endpoint=f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent";payload={"contents":[{"parts":[{"text":"Responde solamente: GEMINI CONECTADO"}]}],"generationConfig":{"temperature":0,"maxOutputTokens":30}}
    try:
        async with httpx.AsyncClient(timeout=40) as c:r=await c.post(endpoint,headers={"x-goog-api-key":key},json=payload)
        if r.status_code!=200:raise HTTPException(r.status_code,"Error de Gemini: "+r.text[:500])
        answer=r.json().get("candidates",[{}])[0].get("content",{}).get("parts",[{}])[0].get("text","")
        if not answer:raise HTTPException(502,"Gemini respondió, pero no devolvió texto")
        return {"status":"success","message":answer,"model":GEMINI_MODEL}
    except HTTPException:raise
    except httpx.TimeoutException:raise HTTPException(504,"Gemini tardó demasiado en responder")
    except httpx.HTTPError:raise HTTPException(502,"No se pudo conectar con Google Gemini")
