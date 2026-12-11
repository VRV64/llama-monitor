CREATE SCHEMA IF NOT EXISTS stat;

CREATE TABLE IF NOT EXISTS stat.llama_metrics (
    id BIGSERIAL PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    online BOOLEAN NOT NULL,
    decode NUMERIC(8, 2) NOT NULL DEFAULT 0,
    prefill NUMERIC(8, 1) NOT NULL DEFAULT 0,
    kv_ratio NUMERIC(5, 1) NOT NULL DEFAULT 0,
    kv_tokens INTEGER NOT NULL DEFAULT 0,
    busy INTEGER NOT NULL DEFAULT 0,
    queued INTEGER NOT NULL DEFAULT 0,
    total_gen BIGINT NOT NULL DEFAULT 0,
    total_prompt BIGINT NOT NULL DEFAULT 0,
    vram_used INTEGER NOT NULL DEFAULT 0,
    vram_total INTEGER NOT NULL DEFAULT 8192,
    gpu_util INTEGER NOT NULL DEFAULT 0,
    temp INTEGER NOT NULL DEFAULT 0,
    power NUMERIC(6, 1) NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_stat_llama_metrics_time
    ON stat.llama_metrics (recorded_at DESC);

CREATE TABLE IF NOT EXISTS stat.llama_requests (
    id BIGSERIAL PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    duration_sec NUMERIC(8, 2) NOT NULL DEFAULT 0,
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    generated_tokens INTEGER NOT NULL DEFAULT 0,
    decode_tok_s NUMERIC(8, 2) NOT NULL DEFAULT 0,
    prefill_tok_s NUMERIC(8, 1) NOT NULL DEFAULT 0,
    peak_vram_mib INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_stat_llama_requests_time
    ON stat.llama_requests (finished_at DESC);
