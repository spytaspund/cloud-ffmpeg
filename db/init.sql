CREATE TABLE api_keys (
    id SERIAL PRIMARY KEY,
    api_key TEXT UNIQUE NOT NULL,
    username TEXT NOT NULL,
    tier TEXT NOT NULL DEFAULT 'free' CHECK (tier IN ('free', 'plus')),
    quota INTEGER NOT NULL DEFAULT 600,
    used INTEGER NOT NULL DEFAULT 0,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE jobs (
    id BIGSERIAL PRIMARY KEY,
    key_id INTEGER NOT NULL REFERENCES api_keys(id),
    cache_key TEXT NOT NULL,
    short_token TEXT UNIQUE NOT NULL,
    video_url TEXT NOT NULL,
    audio_url TEXT,
    preset TEXT NOT NULL,
    overrides JSONB,
    status TEXT NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'processing', 'done', 'failed')),
    object_key TEXT,
    object_size_b BIGINT,
    duration_seconds INTEGER,
    processing_ms INTEGER,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX done_jobs_in_cache ON jobs (cache_key) WHERE status = 'done';

CREATE TABLE usage_logs (
    id BIGSERIAL PRIMARY KEY,
    key_id INTEGER NOT NULL REFERENCES api_keys(id),
    job_id BIGINT NOT NULL REFERENCES jobs(id),
    event TEXT NOT NULL CHECK (event IN ('transcode', 'cache_hit')),
    seconds_used INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO api_keys (api_key, username, tier, quota)
VALUES
    ('dev-plus-key', 'spytaspund', 'plus', 36000),
    ('dev-free-key', 'spytaspund', 'free', 600);