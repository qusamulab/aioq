"""MySQL table definitions and idempotent upgrades."""

from typing import Any

# All timestamps are stored naive-UTC, so every comparison must use
# UTC_TIMESTAMP() rather than NOW(), which follows the session time zone.
_CREATE_TABLES = [
    """
    CREATE TABLE IF NOT EXISTS aioq_jobs (
        id VARCHAR(64) PRIMARY KEY,
        task_name VARCHAR(255) NOT NULL,
        queue VARCHAR(191) NOT NULL DEFAULT 'default',
        status VARCHAR(32) NOT NULL DEFAULT 'pending',
        args JSON NOT NULL,
        kwargs JSON NOT NULL,
        retries INT NOT NULL DEFAULT 0,
        max_retries INT NOT NULL DEFAULT 0,
        retry_delay FLOAT NOT NULL DEFAULT 0,
        retry_backoff TINYINT(1) NOT NULL DEFAULT 0,
        retry_backoff_max FLOAT NOT NULL DEFAULT 600,
        timeout FLOAT NULL,
        enqueued_at DATETIME(6) NOT NULL,
        started_at DATETIME(6) NULL,
        completed_at DATETIME(6) NULL,
        run_at DATETIME(6) NULL,
        result JSON NULL,
        result_ttl INT NOT NULL DEFAULT 3600,
        error TEXT NULL,
        worker_id VARCHAR(64) NULL,
        priority INT NOT NULL DEFAULT 0,
        save_result TINYINT(1) NOT NULL DEFAULT 0,
        dead_letter_queue VARCHAR(191) NULL,
        depends_on JSON NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS aioq_workers (
        worker_id VARCHAR(64) PRIMARY KEY,
        queues JSON NOT NULL,
        registered_at DATETIME(6) NOT NULL,
        last_heartbeat DATETIME(6) NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS aioq_cron_locks (
        lock_key VARCHAR(191) PRIMARY KEY,
        acquired_at DATETIME(6) NOT NULL,
        expires_at DATETIME(6) NOT NULL
    )
    """,
]

# MySQL (unlike MariaDB) has no `ADD COLUMN IF NOT EXISTS` / `CREATE INDEX IF
# NOT EXISTS`, so upgrades are applied only after checking information_schema.
_ADD_COLUMNS = [
    ("retry_backoff", "TINYINT(1) NOT NULL DEFAULT 0"),
    ("retry_backoff_max", "FLOAT NOT NULL DEFAULT 600"),
    ("timeout", "FLOAT NULL"),
    ("result_ttl", "INT NOT NULL DEFAULT 3600"),
    ("dead_letter_queue", "VARCHAR(191) NULL"),
]

_CREATE_INDEXES = [
    ("aioq_jobs_queue_status", "aioq_jobs", "(queue, status)"),
    ("aioq_jobs_run_at", "aioq_jobs", "(run_at)"),
    ("aioq_jobs_claim", "aioq_jobs", "(queue, status, priority, enqueued_at)"),
]


async def _scalar(cur) -> Any:
    """Read the single value of a one-column, one-row result."""
    row = await cur.fetchone()
    if row is None:
        return None
    return row[0] if isinstance(row, tuple | list) else row


async def initialize(cur) -> None:
    """Create tables and apply only the upgrades missing from older schemas."""
    for sql in _CREATE_TABLES:
        await cur.execute(sql)

    for column, ddl in _ADD_COLUMNS:
        await cur.execute(
            "SELECT COUNT(*) FROM information_schema.columns "
            "WHERE table_schema = DATABASE() AND table_name = 'aioq_jobs' "
            "AND column_name = %s",
            (column,),
        )
        if not await _scalar(cur):
            await cur.execute(f"ALTER TABLE aioq_jobs ADD COLUMN {column} {ddl}")

    for name, table, columns in _CREATE_INDEXES:
        await cur.execute(
            "SELECT COUNT(*) FROM information_schema.statistics "
            "WHERE table_schema = DATABASE() AND table_name = %s AND index_name = %s",
            (table, name),
        )
        if not await _scalar(cur):
            await cur.execute(f"CREATE INDEX {name} ON {table} {columns}")
