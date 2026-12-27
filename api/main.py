from fastapi import FastAPI, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from api.schemas import JobResponse, TranscodeRequest, UsageResponse
from api.security import require_api_key, validate_public_url
from contextlib import asynccontextmanager
from storage import ensure_bucket, get_s3_client
from config import settings
import secrets
import hashlib
import json
import asyncpg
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

def make_cache_key(req: TranscodeRequest):
    overrides_json = json.dumps(req.overrides.model_dump(), sort_keys = True) if req.overrides else ""
    raw = f"{req.video_url}|{req.audio_url or ''}|{req.preset}|{overrides_json}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()

def make_short_url(request: Request, token: str) -> str:
    return f"{str(request.base_url).rstrip('/')}/v/{token}"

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

    cache_key = make_cache_key(req)
    overrides_json = json.dumps(req.overrides.model_dump()) if req.overrides else None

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
                download_url=make_short_url(request, cached["short_token"]),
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
            req.preset,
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

    url = make_short_url(request, row["short_token"]) if row["status"] == "done" and row["short_token"] else None
    return JobResponse(
        job_id=row["id"],
        status=row["status"],
        download_url=url,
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
async def stream_video(token: str, request: Request):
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