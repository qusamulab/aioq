"""PostgreSQL table definitions and idempotent upgrades."""

INIT_SQL = """
CREATE TABLE IF NOT EXISTS aioq_jobs (
    id                TEXT PRIMARY KEY,
    task_name         TEXT NOT NULL,
    queue             TEXT NOT NULL DEFAULT 'default',
    status            TEXT NOT NULL DEFAULT 'pending',
    args              JSONB NOT NULL DEFAULT '[]',
    kwargs            JSONB NOT NULL DEFAULT '{}',
    retries           INT NOT NULL DEFAULT 0,
    max_retries       INT NOT NULL DEFAULT 0,
    retry_delay       FLOAT NOT NULL DEFAULT 0,
    retry_backoff     BOOLEAN NOT NULL DEFAULT FALSE,
    retry_backoff_max FLOAT NOT NULL DEFAULT 600,
    timeout           FLOAT,
    enqueued_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at        TIMESTAMPTZ,
    completed_at      TIMESTAMPTZ,
    run_at            TIMESTAMPTZ,
    result            JSONB,
    result_ttl        INT NOT NULL DEFAULT 3600,
    error             TEXT,
    worker_id         TEXT,
    priority          INT NOT NULL DEFAULT 0,
    save_result       BOOLEAN NOT NULL DEFAULT FALSE,
    dead_letter_queue TEXT,
    depends_on        JSONB NOT NULL DEFAULT '[]'
);

-- Idempotent upgrades for tables created by an older aioq.
ALTER TABLE aioq_jobs ADD COLUMN IF NOT EXISTS retry_backoff BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE aioq_jobs ADD COLUMN IF NOT EXISTS retry_backoff_max FLOAT NOT NULL DEFAULT 600;
ALTER TABLE aioq_jobs ADD COLUMN IF NOT EXISTS timeout FLOAT;
ALTER TABLE aioq_jobs ADD COLUMN IF NOT EXISTS result_ttl INT NOT NULL DEFAULT 3600;
ALTER TABLE aioq_jobs ADD COLUMN IF NOT EXISTS dead_letter_queue TEXT;

CREATE INDEX IF NOT EXISTS aioq_jobs_queue_status ON aioq_jobs (queue, status);
CREATE INDEX IF NOT EXISTS aioq_jobs_run_at ON aioq_jobs (run_at) WHERE run_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS aioq_jobs_claim
    ON aioq_jobs (queue, priority DESC, enqueued_at)
    WHERE status IN ('pending', 'retrying');
CREATE INDEX IF NOT EXISTS aioq_jobs_depends_on ON aioq_jobs USING GIN (depends_on);

CREATE TABLE IF NOT EXISTS aioq_workers (
    worker_id       TEXT PRIMARY KEY,
    queues          JSONB NOT NULL DEFAULT '[]',
    registered_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS aioq_cron_locks (
    lock_key    TEXT PRIMARY KEY,
    acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at  TIMESTAMPTZ NOT NULL
);
"""
