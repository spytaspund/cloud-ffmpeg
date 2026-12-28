from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")
    database_url: str
    redis_url: str
    s3_endpoint: str
    s3_public_endpoint: str | None = None
    s3_access_key: str
    s3_secret_key: str
    s3_bucket: str = "videos"
    url_signing_secret: str = "dev-change-me-secret"
    signed_url_ttl_seconds: int = 3600

settings = Settings()  # type: ignore[call-arg]