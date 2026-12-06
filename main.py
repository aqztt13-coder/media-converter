import os
import re
import time
import uuid
import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.templating import Jinja2Templates
from starlette.background import BackgroundTask
from pydantic import BaseModel
import yt_dlp

DOWNLOAD_DIR = "downloads"
COOKIES_PATH = "cookies.txt"
MAX_FILE_AGE_SECONDS = 900
MAX_CONCURRENT_JOBS = 3

os.makedirs(DOWNLOAD_DIR, exist_ok=True)
FILE_REGISTRY: dict[str, dict] = {}
JOBS: dict[str, dict] = {}
INFO_CACHE: dict[str, dict] = {}
SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_JOBS)

if os.getenv("YOUTUBE_COOKIES"):
    with open(COOKIES_PATH, "w", encoding="utf-8") as f:
        f.write(os.getenv("YOUTUBE_COOKIES"))


def format_bytes(size: float | int | None) -> str:
    if not size or size <= 0:
        return "غير محدد"
    for unit in ["B", "KB", "MB", "GB"]:
        if size < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def estimate_sizes(info: dict) -> dict:
    formats = info.get("formats") or []
    duration = info.get("duration") or 0

    audio_formats = [
        f for f in formats
        if f.get("acodec") != "none" and f.get("vcodec") == "none"
    ]
    best_audio_size = 0
    if audio_formats:
        best_audio = max(audio_formats, key=lambda f: f.get("abr") or f.get("tbr") or 0)
        best_audio_size = (
            best_audio.get("filesize")
            or best_audio.get("filesize_approx")
            or ((best_audio.get("abr") or best_audio.get("tbr") or 128) * 125 * duration)
        )

    mp4_sizes = {}
    for q in ["1080", "720", "360"]:
        target_h = int(q)
        candidates = [
            f for f in formats
            if f.get("vcodec") != "none" and (f.get("height") or 0) <= target_h
        ]
        if candidates:
            best_v = max(candidates, key=lambda f: (f.get("height") or 0, f.get("tbr") or 0))
            v_size = (
                best_v.get("filesize")
                or best_v.get("filesize_approx")
                or ((best_v.get("tbr") or 0) * 125 * duration)
            )
            total = v_size if best_v.get("acodec") != "none" else (v_size + best_audio_size)
            mp4_sizes[q] = format_bytes(total)
        else:
            mp4_sizes[q] = "غير متاح"

    mp3_sizes = {}
    for br in ["320", "192", "128"]:
        mp3_sizes[br] = format_bytes(int(br) * 125 * duration) if duration else "غير محدد"

    return {"mp4": mp4_sizes, "mp3": mp3_sizes}


async def sweep_old_files():
    while True:
        await asyncio.sleep(300)
        now = time.time()
        expired = [t for t, d in list(FILE_REGISTRY.items()) if now - d["created"] > MAX_FILE_AGE_SECONDS]
        for token in expired:
            data = FILE_REGISTRY.pop(token, None)
            JOBS.pop(token, None)
            if data and os.path.exists(data["path"]):
                try:
                    os.remove(data["path"])
                except OSError:
                    pass

        expired_cache = [u for u, c in list(INFO_CACHE.items()) if now - c["ts"] > 600]
        for u in expired_cache:
            INFO_CACHE.pop(u, None)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(sweep_old_files())
    yield
    task.cancel()


app = FastAPI(title="Media Converter", lifespan=lifespan)
templates = Jinja2Templates(directory="templates")


class UrlRequest(BaseModel):
    url: str


class DownloadRequest(BaseModel):
    url: str
    format_type: str = "mp4"
    quality: str = "720"


def validate_url(url: str) -> str:
    url = url.strip()
    if not re.match(r"^https?://", url):
        raise HTTPException(status_code=400, detail="رابط غير صالح")
    return url


def sanitize_filename(name: str) -> str:
    return re.sub(r'[\\/*?:"<>|]', "", name).strip()[:100] or "media"


def base_ydl_opts() -> dict:
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "source_address": "0.0.0.0",
        "socket_timeout": 10,
        "concurrent_fragment_downloads": 8,
        "http_chunk_size": 10485760,
        "buffersize": 1024 * 1024,
        "retries": 3,
        "extractor_args": {
            "youtube": {
                "player_client": ["android", "web"],
                "skip": ["hls", "dash", "translated_subs"],
            }
        },
    }
    if os.path.exists(COOKIES_PATH):
        opts["cookiefile"] = COOKIES_PATH
    if os.getenv("PROXY_URL"):
        opts["proxy"] = os.getenv("PROXY_URL")
    return opts


def cleanup_file(token: str, path: str):
    FILE_REGISTRY.pop(token, None)
    JOBS.pop(token, None)
    if os.path.exists(path):
        try:
            os.remove(path)
        except OSError:
            pass


def _extract_info(url: str):
    if url in INFO_CACHE and (time.time() - INFO_CACHE[url]["ts"] < 600):
        return INFO_CACHE[url]["data"]

    opts = base_ydl_opts()
    opts["skip_download"] = True

    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)
        INFO_CACHE[url] = {"data": info, "ts": time.time()}
        return info


def _run_download_job(token: str, url: str, format_type: str, quality: str):
    output_template = os.path.join(DOWNLOAD_DIR, f"{token}.%(ext)s")
    opts = base_ydl_opts()
    opts["outtmpl"] = output_template

    def progress_hook(d):
        if d["status"] == "downloading":
            total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
            downloaded = d.get("downloaded_bytes") or 0
            percent = (downloaded / total * 100) if total > 0 else 0
            speed = d.get("speed") or 0
            JOBS[token].update({
                "status": "downloading",
                "percent": round(min(percent, 99.0), 1),
                "downloaded": format_bytes(downloaded),
                "total": format_bytes(total),
                "speed": f"{format_bytes(speed)}/s" if speed else "...",
                "message": "جاري التحميل من المصدر...",
            })
        elif d["status"] == "finished":
            JOBS[token].update({
                "status": "processing",
                "percent": 99.0,
                "message": "جاري الدمج والتحويل عبر FFmpeg...",
            })

    opts["progress_hooks"] = [progress_hook]

    if format_type == "mp3":
        opts["format"] = "bestaudio/best"
        opts["postprocessors"] = [
            {
                "key": "FFmpegExtractAudio",
                "preferredcodec": "mp3",
                "preferredquality": quality,
            }
        ]
        opts["postprocessor_args"] = {"ffmpeg": ["-threads", "0"]}
        expected_ext = "mp3"
    else:
        opts["format"] = f"bestvideo[height<={quality}][ext=mp4]+bestaudio[ext=m4a]/best[height<={quality}][ext=mp4]/best"
        opts["merge_output_format"] = "mp4"
        expected_ext = "mp4"

    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=True)
        title = sanitize_filename(info.get("title", "media"))

    file_path = os.path.join(DOWNLOAD_DIR, f"{token}.{expected_ext}")
    if not os.path.exists(file_path):
        raise RuntimeError("لم يتم إنشاء الملف بعد التحويل")

    actual_size = format_bytes(os.path.getsize(file_path))
    FILE_REGISTRY[token] = {
        "path": file_path,
        "filename": f"{title}.{expected_ext}",
        "created": time.time(),
    }

    JOBS[token].update({
        "status": "done",
        "percent": 100.0,
        "actual_size": actual_size,
        "download_url": f"/api/download/{token}",
        "filename": f"{title}.{expected_ext}",
        "message": f"اكتمل التحويل! الحجم الفعلي: {actual_size}",
    })


async def process_job_async(token: str, url: str, format_type: str, quality: str):
    async with SEMAPHORE:
        try:
            await asyncio.to_thread(_run_download_job, token, url, format_type, quality)
        except Exception as e:
            JOBS[token].update({
                "status": "error",
                "message": f"فشل التحويل: {str(e)}",
            })


@app.get("/", response_class=HTMLResponse)
async def home(request: Request):
    return templates.TemplateResponse(request=request, name="index.html")


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/api/info")
async def get_video_info(payload: UrlRequest):
    url = validate_url(payload.url)
    try:
        info = await asyncio.to_thread(_extract_info, url)
        duration = info.get("duration") or 0
        minutes, seconds = divmod(int(duration), 60)
        return {
            "title": info.get("title", "بدون عنوان"),
            "thumbnail": info.get("thumbnail", ""),
            "uploader": info.get("uploader", ""),
            "duration": f"{minutes}:{seconds:02d}",
            "sizes": estimate_sizes(info),
        }
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"تعذر قراءة الرابط: {str(e)}")


@app.post("/api/convert")
async def convert_media(payload: DownloadRequest):
    url = validate_url(payload.url)
    token = uuid.uuid4().hex
    JOBS[token] = {
        "status": "queued",
        "percent": 0.0,
        "downloaded": "0 B",
        "total": "...",
        "speed": "...",
        "message": "جاري تجهيز التحميل...",
    }
    asyncio.create_task(process_job_async(token, url, payload.format_type, payload.quality))
    return {"job_id": token}


@app.get("/api/progress/{job_id}")
async def get_progress(job_id: str):
    job = JOBS.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="المهمة غير موجودة")
    return job


@app.get("/api/download/{token}")
async def download_file(token: str):
    file_data = FILE_REGISTRY.get(token)
    if not file_data or not os.path.exists(file_data["path"]):
        raise HTTPException(status_code=404, detail="الرابط منتهي الصلاحية")

    return FileResponse(
        path=file_data["path"],
        filename=file_data["filename"],
        media_type="application/octet-stream",
        background=BackgroundTask(cleanup_file, token, file_data["path"]),
    )