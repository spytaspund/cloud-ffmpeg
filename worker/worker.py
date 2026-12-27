import asyncio
import os
import json
import subprocess
import tempfile
import time
import asyncpg
import redis
from config import settings
from storage import ensure_bucket, upload_file

QUEUE_NAME = "transcode_jobs"

PRESETS = {
    "legacy": {
        "max_width": 480,
        "fps": 30,
        "video_bitrate": 800,
        "audio_bitrate": 96,
        "h264_profile": "baseline",
        "h264_level": "3.0",
    },
    "lowend": {
        "max_width": 640,
        "fps": 30,
        "video_bitrate": 1200,
        "audio_bitrate": 96,
        "h264_profile": "main",
        "h264_level": "3.1",
    },
    "web": {
        "max_width": 1280,
        "fps": 30,
        "video_bitrate": 2500,
        "audio_bitrate": 128,
        "h264_profile": "high",
        "h264_level": "4.0",
    },
}

def build_ffmpeg_cmd(video_url: str, audio_url: str | None, preset: str, overrides: dict | None, output_path: str) -> list[str]:
    cfg = dict(PRESETS[preset])
    if overrides:
        for k in ("max_width", "fps", "video_bitrate", "audio_bitrate"):
            if k in overrides and overrides[k] is not None:
                cfg[k] = overrides[k]

    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-protocol_whitelist", "https,http,tls,tcp,crypto",
        "-rw_timeout", "15000000",
        "-i", video_url,
    ]

    if audio_url:
        cmd += [
            "-protocol_whitelist", "https,http,tls,tcp,crypto",
            "-rw_timeout", "15000000",
            "-i", audio_url,
            "-map", "0:v:0",
            "-map", "1:a:0?",
            "-shortest",
        ]
    else:
        cmd += ["-map", "0:v:0", "-map", "0:a:0?"]

    legacy_video_flags = ["-refs", "1", "-bf", "0", "-g", "30"] if preset == "legacy" else []
    legacy_audio_flags = ["-profile:a", "aac_low", "-ar", "44100", "-brand", "mp42"] if preset == "legacy" else []

    cmd += [
        "-t", "300",
        "-c:v", "libx264",
        "-profile:v", cfg["h264_profile"],
        "-level", cfg["h264_level"],
        "-pix_fmt", "yuv420p",
        *legacy_video_flags,
        "-vf", f"scale='min({cfg['max_width']},iw)':-2,fps={cfg['fps']}",
        "-b:v", f"{cfg['video_bitrate']}k",
        "-maxrate", f"{cfg['video_bitrate']}k",
        "-bufsize", f"{cfg['video_bitrate'] * 2}k",
        "-c:a", "aac", "-b:a", f"{cfg['audio_bitrate']}k", "-ac", "2",
        *legacy_audio_flags,
        "-movflags", "+faststart",
        "-fs", "100M",
        output_path,
    ]
    return cmd

def probe_duration_seconds(path: str) -> int:
    res = subprocess.run(
        [
            "ffprobe", "-v", "error",
            "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1",
            path,
        ],
        capture_output = True, text = True, timeout = 15,
    )

    try:
        return max(1, round(float(res.stdout.strip())))
    except (ValueError, TypeError):
        return 1

async def process_job(db: asyncpg.Pool, job_id: int) -> None:
    async with db.acquire() as conn:
        job = await conn.fetchrow(
            "SELECT id, key_id, cache_key, video_url, audio_url, preset, overrides "
            "FROM jobs WHERE id = $1", job_id,
        )
        if not job:
            return
        await conn.execute("UPDATE jobs SET status = 'processing', updated_at = NOW() WHERE id = $1", job_id)

    overrides = json.loads(job["overrides"]) if isinstance(job["overrides"], str) else job["overrides"]
    object_key = f"{job["cache_key"]}.mp4"
    start = time.monotonic()

    try:
        with tempfile.TemporaryDirectory() as tmp:
            out_path = os.path.join(tmp, "out.mp4")
            cmd = build_ffmpeg_cmd(job["video_url"], job["audio_url"], job["preset"], overrides, out_path)
            subprocess.run(cmd, check = True, capture_output = True, text = True, timeout = 120)

            processing_ms = int((time.monotonic() - start) * 1000)
            size_bytes = os.path.getsize(out_path)
            duration_sec = probe_duration_seconds(out_path)

            upload_file(out_path, object_key)

            async with db.acquire() as conn:
                await conn.execute(
                    "UPDATE jobs SET status = 'done', object_key = $1, object_size_b = $2, "
                    "duration_seconds = $3, processing_ms = $4, updated_at = NOW() WHERE id = $5",
                    object_key, size_bytes, duration_sec, processing_ms, job_id,
                )

                await conn.execute("UPDATE api_keys SET used = used + $1 WHERE id = $2", duration_sec, job["key_id"])

                await conn.execute(
                    "INSERT INTO usage_logs (key_id, job_id, event, seconds_used) "
                    "VALUES ($1, $2, 'transcode', $3)",
                    job["key_id"], job_id, duration_sec,
                )
            print(f"[Worker] job {job_id} done in {processing_ms}ms ({duration_sec}s, {size_bytes}B)", flush = True)
    except Exception as e:
        msg = (getattr(e, "stderr", None) or str(e))[:500]
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET status = 'failed', error_message = $1, updated_at = NOW() WHERE id = $2",
                msg, job_id,
            )
        print(f"[Worker] job {job_id} FAILED: {msg}", flush = True)

async def main() -> None:
    ensure_bucket()
    db = await asyncpg.create_pool(settings.database_url, min_size = 1, max_size = 3)
    r = redis.from_url(settings.redis_url, decode_responses=True, socket_timeout=10)
    print("[Worker] listening on", QUEUE_NAME, flush = True)

    try:
        while True:
            item = await asyncio.to_thread(r.brpop, QUEUE_NAME, 5)
            if not item:
                continue
            _, raw_id = item
            await process_job(db, int(raw_id))
    finally:
        await db.close()

if __name__ == "__main__":
    asyncio.run(main())