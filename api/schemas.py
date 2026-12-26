from typing import Literal
from pydantic import BaseModel, Field, HttpUrl

class TranscodeOverrides(BaseModel):
    video_codec: Literal["h264"] = "h264"
    max_width: int = Field(default=480, ge=160, le=1280)
    fps: int = Field(default=30, ge=15, le=60)
    video_bitrate: int = Field(default=800, ge=100, le=4000) # в КБит/с
    audio_bitrate: int = Field(default=96, ge=32, le=256) # в КБит/с

class TranscodeRequest(BaseModel):
    video_url: HttpUrl
    audio_url: HttpUrl | None = None
    preset: Literal["legacy", "lowend", "web"] = "web"
    overrides: TranscodeOverrides | None = None

class JobResponse(BaseModel):
    job_id: int
    status: str
    cache_hit: bool = False
    download_url: str | None = None
    short_url: str | None = None
    processing_ms: int | None = None
    error_message: str | None = None

class UsageResponse(BaseModel):
    tier: str
    quota: int
    used: int
    left: int
    cache_hits: int
    transcode_count: int