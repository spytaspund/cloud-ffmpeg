from fastapi import FastAPI, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from api.schemas import JobResponse, TranscodeRequest, UsageResponse
from api.security import require_api_key, validate_public_url
from contextlib import asynccontextmanager
from storage import ensure_bucket, get_s3_client
from config import settings
import secrets
import json
import asyncpg
import hashlib
import hmac
import time
from fastapi import Query
import redis.asyncio as aioredis

@asynccontextmanager
async def lifespan(app: FastAPI):
    # создаём клиенты pSQL и Redis ОДИН РАЗ при старте сервера + инициализируем бакет RustFS
    app.state.db = await asyncpg.create_pool(settings.database_url, min_size = 1, max_size = 10)
    app.state.redis = aioredis.from_url(settings.redis_url, decode_responses = True)
    ensure_bucket()

    yield # конец настройки - дальше идёт оснавная логика fastAPI

    # остановка сервера - закрываем клиентские соединения
    await app.state.db.close()
    await app.state.redis.aclose()

app = FastAPI(lifespan = lifespan)
QUEUE_NAME = "transcode_jobs"

def make_cache_key(req: TranscodeRequest, preset: str) -> str:
    overrides_json = json.dumps(req.overrides.model_dump(), sort_keys=True) if req.overrides else ""
    raw = f"{req.video_url}|{req.audio_url or ''}|{preset}|{overrides_json}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()

def make_signed_url(base_url: str, token: str, user_agent: str, ttl: int | None = None) -> str:
    exp = int(time.time()) + (ttl or settings.signed_url_ttl_seconds)
    msg = f"{token}:{exp}:{user_agent}".encode("utf-8")
    sig = hmac.new(settings.url_signing_secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()[:16]
    return f"{base_url}/v/{token}?exp={exp}&sig={sig}"


def verify_signed_url(token: str, exp: int, sig: str, user_agent: str) -> None:
    if exp < int(time.time()):
        raise HTTPException(status_code=403, detail="Link expired")
    msg = f"{token}:{exp}:{user_agent}".encode("utf-8")
    expected = hmac.new(settings.url_signing_secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()[:16]
    if not hmac.compare_digest(expected, sig):
        raise HTTPException(status_code=403, detail="Invalid signature")


def preset_by_useragent(user_agent: str) -> str:
    ua = (user_agent or "").lower()
    if any(k in ua for k in ("iphone os 2_", "iphone os 3_", "iphone os 4_", "cpu os 3_", "cpu os 4_", "ipod")):
        return "legacy"
    if any(k in ua for k in ("android 2.", "android 3.", "android 4.", "symbian", "blackberry", "playstation portable")):
        return "lowend"
    return "web"

@app.get("/health")
async def health():
    checks = {"database": "ok", "queue": "ok"}

    try:
        async with app.state.db.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception as e:
        checks["database"] = f"error ({e})"

    try:
        await app.state.redis.ping()
    except Exception as e:
        checks["queue"] = f"error ({e})"

    healthy = checks["database"] == "ok" and checks["queue"] == "ok"
    return JSONResponse(status_code = 200 if healthy else 503, content = {"status": "ok" if healthy else "degraded", "checks": checks})

@app.post("/transcode", response_model = JobResponse)
async def transcode(request: Request, req: TranscodeRequest, key: dict = Depends(require_api_key)):
    if req.overrides is not None and key["tier"] != "plus":
        raise HTTPException(status_code = 403, detail = "Overrides are available only for the plus tier.")

    video_url = str(req.video_url)
    audio_url = str(req.audio_url) if req.audio_url else None

    validate_public_url(video_url)
    if audio_url:
        validate_public_url(audio_url)

    user_agent = request.headers.get("user-agent", "")
    resolved_preset = preset_by_useragent(user_agent) if req.preset == "auto" else req.preset

    cache_key = make_cache_key(req, resolved_preset)
    overrides_json = json.dumps(req.overrides.model_dump()) if req.overrides else None
    base_url = str(request.base_url).rstrip("/")

    async with app.state.db.acquire() as conn:
        cached = await conn.fetchrow(
            "SELECT id, short_token, processing_ms FROM jobs "
            "WHERE cache_key = $1 AND status = 'done' ORDER BY id DESC LIMIT 1",
            cache_key,
        )

        if cached and cached["short_token"]:
            await conn.execute(
                "INSERT INTO usage_logs (key_id, job_id, event, seconds_used) "
                "VALUES ($1, $2, 'cache_hit', 0)", key["id"], cached["id"],
            )

            return JobResponse(
                job_id=cached["id"],
                status="done",
                cache_hit=True,
                download_url=make_signed_url(base_url, cached["short_token"], user_agent),
                processing_ms=cached["processing_ms"],
            )
    
        if key["used"] >= key["quota"]:
            raise HTTPException(status_code = 429, detail = "Quota exceeded")

        short_token = secrets.token_hex(6)
        job_id = await conn.fetchval(
            "INSERT INTO jobs (key_id, cache_key, short_token, video_url, audio_url, preset, overrides, status) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, 'queued') RETURNING id",
            key["id"],
            cache_key,
            short_token,
            video_url,
            audio_url,
            resolved_preset,
            overrides_json,
        )

    await app.state.redis.lpush(QUEUE_NAME, str(job_id))
    return JSONResponse(status_code = 202, content = JobResponse(job_id = job_id, status = "queued").model_dump())

@app.get("/jobs/{job_id}", response_model = JobResponse)
async def get_job(request: Request, job_id: int, key: dict = Depends(require_api_key)):
    async with app.state.db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, key_id, status, short_token, processing_ms, error_message "
            "FROM jobs WHERE id = $1", job_id,
        )

    if not row or row["key_id"] != key["id"]:
        raise HTTPException(status_code = 404, detail = "Job not found")

    download_url = None
    if row["status"] == "done" and row["short_token"]:
        base_url = str(request.base_url).rstrip("/")
        user_agent = request.headers.get("user-agent", "")
        download_url = make_signed_url(base_url, row["short_token"], user_agent)

    return JobResponse(
        job_id=row["id"],
        status=row["status"],
        download_url=download_url,
        processing_ms=row["processing_ms"],
        error_message=row["error_message"],
    )

@app.get("/usage", response_model = UsageResponse)
async def usage(key: dict = Depends(require_api_key)):
    async with app.state.db.acquire() as conn:
        cache_hits = await conn.fetchval("SELECT COUNT(*) FROM usage_logs WHERE key_id = $1 AND event = 'cache_hit'", key["id"])
        transcode_count = await conn.fetchval("SELECT COUNT(*) FROM usage_logs WHERE key_id = $1 AND event = 'transcode'", key["id"])

    return UsageResponse(
        tier = key["tier"],
        quota = key["quota"],
        used = key["used"],
        left = max(0, key["quota"] - key["used"]),
        cache_hits = cache_hits,
        transcode_count = transcode_count,
    )

# короткие ссылки на видео
@app.api_route("/v/{token}", methods=["GET", "HEAD"])
async def stream_video(
    token: str,
    request: Request,
    exp: int = Query(...),
    sig: str = Query(...),
):
    user_agent = request.headers.get("user-agent", "")
    verify_signed_url(token, exp, sig, user_agent)

    async with app.state.db.acquire() as conn:
        object_key = await conn.fetchval(
            "SELECT object_key FROM jobs WHERE short_token = $1 AND status = 'done'",
            token,
        )
    if not object_key:
        raise HTTPException(status_code=404, detail="Video not found")

    s3 = get_s3_client()
    params = {"Bucket": settings.s3_bucket, "Key": object_key}
    range_header = request.headers.get("range")
    if range_header:
        params["Range"] = range_header

    obj = s3.get_object(**params)
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(obj["ContentLength"]),
        "Content-Disposition": 'inline; filename="video.mp4"',
    }
    if "ContentRange" in obj:
        headers["Content-Range"] = obj["ContentRange"]

    status_code = 206 if range_header else 200
    return StreamingResponse(
        obj["Body"].iter_chunks(chunk_size=64 * 1024),
        status_code=status_code,
        media_type=obj.get("ContentType", "video/mp4"),
        headers=headers,
    )