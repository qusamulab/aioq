"""
Unit tests for MySQLBroker that work without a live MySQL instance.

All aiomysql calls are mocked so these tests run in any environment,
regardless of whether aiomysql is installed.
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from aioq.models import Job, JobStatus


@pytest.fixture
def patch_aiomysql(monkeypatch):
    """Use the same mocked driver whether or not the MySQL extra is installed."""
    driver = MagicMock(name="aiomysql")
    driver.DictCursor = object()
    monkeypatch.delitem(sys.modules, "aioq.backends.mysql", raising=False)
    monkeypatch.setitem(sys.modules, "aiomysql", driver)
    return driver


@pytest.fixture
def database(patch_aiomysql):
    """Mock the pool and its two nested async context managers."""
    cursor = AsyncMock()
    cursor.fetchone.return_value = None
    cursor.fetchall.return_value = []
    cursor.rowcount = 0

    conn = AsyncMock()
    conn.cursor = MagicMock()
    conn.cursor.return_value.__aenter__.return_value = cursor

    pool = MagicMock()
    pool.acquire.return_value.__aenter__.return_value = conn
    pool.wait_closed = AsyncMock()
    patch_aiomysql.create_pool = AsyncMock(return_value=pool)
    return pool, conn, cursor


@pytest.fixture
def broker_cls(patch_aiomysql):
    """Import MySQLBroker after aiomysql has been patched."""
    from aioq.backends.mysql import MySQLBroker  # noqa: PLC0415

    return MySQLBroker


@pytest.fixture
def connected(broker_cls, database):
    """Skip schema setup when testing individual queries."""
    pool, conn, cursor = database
    broker = broker_cls()
    broker._pool = pool
    return broker, conn, cursor


async def test_instantiation(broker_cls):
    """MySQLBroker can be instantiated with keyword args."""
    broker = broker_cls(
        host="db.example.com",
        port=3307,
        user="alice",
        password="secret",
        db="mydb",
        min_size=1,
        max_size=5,
    )

    assert broker.host == "db.example.com"
    assert broker.port == 3307
    assert broker.user == "alice"
    assert broker.password == "secret"
    assert broker.db == "mydb"
    assert broker.min_size == 1
    assert broker.max_size == 5
    assert broker._pool is None


async def test_connect_calls_create_pool(broker_cls, patch_aiomysql, database):
    """connect() calls aiomysql.create_pool with the right keyword arguments."""
    pool, _, _ = database

    broker = broker_cls(host="localhost", port=3306, user="root", password="pw", db="aioq")
    await broker.connect()

    patch_aiomysql.create_pool.assert_awaited_once_with(
        host="localhost",
        port=3306,
        user="root",
        password="pw",
        db="aioq",
        minsize=2,
        maxsize=10,
        autocommit=True,
    )
    assert broker._pool is pool


async def test_pool_property_raises_before_connect(broker_cls):
    """Accessing .pool before connect() raises RuntimeError."""
    broker = broker_cls()
    with pytest.raises(RuntimeError, match="connect()"):
        _ = broker.pool


async def test_disconnect_closes_pool(broker_cls, database):
    """disconnect() closes the pool and sets _pool to None."""
    pool, _, _ = database

    broker = broker_cls()
    await broker.connect()

    await broker.disconnect()

    pool.close.assert_called_once()
    pool.wait_closed.assert_awaited_once()
    assert broker._pool is None


@pytest.mark.parametrize("configured", [False, True])
async def test_enqueue_executes_insert(connected, configured):
    """enqueue() runs an INSERT ... ON DUPLICATE KEY UPDATE statement."""
    broker, _, cursor = connected

    local_time = datetime(2026, 1, 1, 9, tzinfo=timezone(timedelta(hours=9)))
    options = (
        {
            "args": [0, False, "日本語"],
            "kwargs": {"nested": {"value": None}},
            "max_retries": 5,
            "retry_delay": 7.5,
            "retry_backoff": True,
            "retry_backoff_max": 90,
            "timeout": 30,
            "save_result": True,
            "result_ttl": 60,
            "priority": 10,
            "dead_letter_queue": "dlq",
            "enqueued_at": local_time,
            "run_at": local_time,
        }
        if configured
        else {}
    )
    job = Job(task_name="tasks.add", queue="default", **options)
    await broker.enqueue(job)

    cursor.execute.assert_awaited()
    sql, params = cursor.execute.call_args[0]
    assert "INSERT INTO aioq_jobs" in sql
    assert "ON DUPLICATE KEY UPDATE" in sql
    columns = sql.split("INSERT INTO aioq_jobs (")[1].split(")")[0]
    row = dict(zip((column.strip() for column in columns.split(",")), params, strict=True))
    assert sql.split("VALUES (")[1].split(")")[0].count("%s") == len(params)
    assert row["enqueued_at"].tzinfo is None
    assert type(row["retry_backoff"]) is int
    assert type(row["save_result"]) is int
    stored = {
        "started_at": None,
        "completed_at": None,
        "result": None,
        "error": None,
        "worker_id": None,
        **row,
    }
    assert broker.row_to_job(stored) == job


async def test_batch_converts_each_row_before_executemany(connected):
    broker, _, cursor = connected
    jobs = [
        Job(task_name="t", queue="q", args=[i], retry_backoff=bool(i), run_at=datetime.now(UTC))
        for i in range(2)
    ]
    await broker.enqueue_many(jobs)

    cursor.executemany.assert_awaited_once()
    sql, rows = cursor.executemany.call_args.args
    assert "ON DUPLICATE KEY UPDATE" in sql
    columns = sql.split("INSERT INTO aioq_jobs (")[1].split(")")[0].split(", ")
    for job, params in zip(jobs, rows, strict=True):
        row = dict(zip(columns, params, strict=True))
        assert row["run_at"] == job.run_at.replace(tzinfo=None)
        assert row["args"] == json.dumps(job.args)
        assert type(row["retry_backoff"]) is int


async def test_empty_purge_filter_only_cleans_up_cron_locks(connected):
    broker, _, cursor = connected

    assert await broker.purge(0, statuses=[]) == 0

    cursor.execute.assert_awaited_once()
    assert "DELETE FROM aioq_cron_locks" in cursor.execute.call_args.args[0]


async def test_row_to_job_converts_dict(broker_cls):
    """row_to_job() converts a dict row into a Job object.

    The row deliberately omits the columns added after 0.4 to prove a table
    whose migrations have not run yet still maps cleanly.
    """
    now = datetime.now(UTC)
    row = {
        "id": "abc-123",
        "task_name": "tasks.send_email",
        "queue": "emails",
        "status": "pending",
        "args": json.dumps([1, 2]),
        "kwargs": json.dumps({"to": "a@b.com"}),
        "retries": 0,
        "max_retries": 3,
        "retry_delay": 5.0,
        "enqueued_at": now.replace(tzinfo=None),  # naive, as MySQL returns
        "started_at": None,
        "completed_at": None,
        "run_at": None,
        "result": None,
        "error": None,
        "worker_id": None,
        "save_result": 0,
    }

    job = broker_cls.row_to_job(row)

    assert isinstance(job, Job)
    assert job.id == "abc-123"
    assert job.task_name == "tasks.send_email"
    assert job.queue == "emails"
    assert job.status == JobStatus.pending
    assert job.args == [1, 2]
    assert job.kwargs == {"to": "a@b.com"}
    assert job.max_retries == 3
    assert job.retry_delay == 5.0
    assert job.enqueued_at.tzinfo is not None
    assert job.save_result is False
    # Columns missing from the row fall back to the model defaults.
    assert job.timeout is None
    assert job.retry_backoff is False
    assert job.dead_letter_queue is None
    assert job.depends_on == []


async def test_row_to_job_reads_new_columns(broker_cls):
    """row_to_job() picks up the timeout/backoff/DLQ columns when present."""
    now = datetime.now(UTC)
    job = broker_cls.row_to_job(
        {
            "id": "abc-123",
            "task_name": "tasks.send_email",
            "queue": "emails",
            "status": "dead",
            "args": "[]",
            "kwargs": "{}",
            "retries": 3,
            "max_retries": 3,
            "retry_delay": 1.5,
            "retry_backoff": 1,
            "retry_backoff_max": 120.0,
            "timeout": 30.0,
            "enqueued_at": now.replace(tzinfo=None),
            "started_at": None,
            "completed_at": None,
            "run_at": None,
            "result": None,
            "result_ttl": 60,
            "error": "boom",
            "worker_id": None,
            "priority": 10,
            "save_result": 1,
            "dead_letter_queue": "emails-dlq",
            "depends_on": json.dumps(["dep-1"]),
        }
    )

    assert job.timeout == 30.0
    assert job.retry_backoff is True
    assert job.retry_backoff_max == 120.0
    assert job.result_ttl == 60
    assert job.priority == 10
    assert job.dead_letter_queue == "emails-dlq"
    assert job.depends_on == ["dep-1"]


# ----------------------------------------------------------------------
# Schema migrations
# ----------------------------------------------------------------------


async def test_connect_creates_every_table(broker_cls, database):
    pool, _, cursor = database

    broker = broker_cls()
    await broker.connect()

    statements = [call[0][0] for call in cursor.execute.call_args_list]
    joined = "\n".join(statements)
    for table in ("aioq_jobs", "aioq_workers", "aioq_cron_locks"):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in joined


async def test_connect_never_uses_create_index_if_not_exists(broker_cls, database):
    """MySQL rejects that syntax — only MariaDB accepts it."""
    pool, _, cursor = database

    await broker_cls().connect()

    statements = "\n".join(call[0][0] for call in cursor.execute.call_args_list)
    assert "CREATE INDEX IF NOT EXISTS" not in statements
    assert "ADD COLUMN IF NOT EXISTS" not in statements


async def test_migrations_probe_information_schema(broker_cls, database):
    pool, _, cursor = database

    await broker_cls().connect()

    statements = "\n".join(call[0][0] for call in cursor.execute.call_args_list)
    assert "information_schema.columns" in statements
    assert "information_schema.statistics" in statements


async def test_missing_columns_are_added(broker_cls, database):
    """fetchone() -> None means "column absent", so an ALTER must follow."""
    pool, _, cursor = database

    await broker_cls().connect()

    statements = "\n".join(call[0][0] for call in cursor.execute.call_args_list)
    for column in ("dead_letter_queue", "timeout", "retry_backoff", "result_ttl"):
        assert f"ADD COLUMN {column}" in statements


async def test_existing_columns_are_left_alone(broker_cls, database):
    pool, _, cursor = database
    cursor.fetchone = AsyncMock(return_value=(1,))  # everything already there

    await broker_cls().connect()

    statements = "\n".join(call[0][0] for call in cursor.execute.call_args_list)
    assert "ADD COLUMN" not in statements
    assert "CREATE INDEX" not in statements


# ----------------------------------------------------------------------
# UTC handling
# ----------------------------------------------------------------------


async def test_timestamp_comparisons_use_utc_not_session_time(connected):
    """Timestamps are stored naive-UTC, so NOW() would compare against the
    session time zone and skew every deferred job."""
    broker, _, cursor = connected

    await broker.dequeue(["default"], timeout=0.01)

    dequeue_sql = [c[0][0] for c in cursor.execute.call_args_list if "FOR UPDATE" in c[0][0]]
    assert dequeue_sql, "expected a claim query"
    assert "UTC_TIMESTAMP" in dequeue_sql[0]
    assert "NOW()" not in dequeue_sql[0]


async def test_aware_timestamps_are_converted_to_utc_before_storage(connected):
    broker, _, cursor = connected

    jst = timezone(timedelta(hours=9))
    run_at = datetime(2026, 1, 1, 21, 0, tzinfo=jst)
    await broker.enqueue(Job(task_name="t", queue="default", run_at=run_at))

    _, params = cursor.execute.call_args[0]
    stored = [p for p in params if isinstance(p, datetime)]
    # 21:00 JST is 12:00 UTC, stored without tzinfo.
    assert any(p.hour == 12 and p.tzinfo is None for p in stored)


# ----------------------------------------------------------------------
# Claiming
# ----------------------------------------------------------------------


async def test_dequeue_claims_pending_and_retrying(connected):
    broker, _, cursor = connected

    await broker.dequeue(["default", "high"], timeout=0.01)

    claim = next(c for c in cursor.execute.call_args_list if "FOR UPDATE" in c[0][0])
    sql, params = claim[0]
    assert "SKIP LOCKED" in sql
    assert "ORDER BY priority DESC, enqueued_at" in sql
    assert params == ("default", "high", "pending", "retrying")


async def test_dequeue_rolls_back_when_no_row_is_available(connected):
    broker, conn, _ = connected

    assert await broker.dequeue(["default"], timeout=0.01) is None

    conn.rollback.assert_awaited()
    conn.commit.assert_not_awaited()


# ----------------------------------------------------------------------
# Mutations
# ----------------------------------------------------------------------


async def test_update_job_writes_run_at(connected):
    """Without run_at a deferred retry would become runnable immediately."""
    broker, _, cursor = connected

    await broker.update_job(Job(task_name="t", queue="default"))

    sql, _ = cursor.execute.call_args[0]
    assert "UPDATE aioq_jobs" in sql
    assert "run_at" in sql


async def test_retry_job_uses_rowcount(connected):
    broker, _, cursor = connected
    cursor.rowcount = 1

    assert await broker.retry_job("job-1") is True
    sql, _ = cursor.execute.call_args[0]
    assert "status IN ('failed', 'cancelled')" in sql
    assert "run_at       = NULL" in sql


async def test_retry_job_false_when_nothing_matched(connected):
    broker, _, cursor = connected
    cursor.rowcount = 0

    assert await broker.retry_job("job-1") is False


async def test_cancel_job_only_targets_unstarted_jobs(connected):
    broker, _, cursor = connected
    cursor.rowcount = 1

    assert await broker.cancel_job("job-1") is True
    sql, _ = cursor.execute.call_args[0]
    assert "status IN ('pending', 'retrying', 'waiting')" in sql


# ----------------------------------------------------------------------
# Querying
# ----------------------------------------------------------------------


async def test_list_jobs_builds_filters(connected):
    broker, _, cursor = connected

    await broker.list_jobs(queue="emails", status=JobStatus.failed, limit=5, offset=10)

    sql, params = cursor.execute.call_args[0]
    assert "WHERE queue = %s AND status = %s" in sql
    assert "LIMIT %s OFFSET %s" in sql
    assert params == ["emails", "failed", 5, 10]


async def test_queue_stats_groups_rows(connected):
    rows = [
        {"queue": "default", "status": "pending", "cnt": 2},
        {"queue": "default", "status": "dead", "cnt": 1},
    ]
    broker, _, cursor = connected
    cursor.fetchall = AsyncMock(return_value=rows)

    assert await broker.queue_stats() == {"default": {"pending": 2, "dead": 1}}


async def test_dependency_lookup_uses_json_contains(connected):
    broker, _, cursor = connected

    await broker._fetch_waiting_dependents("dep-1")

    sql, params = cursor.execute.call_args[0]
    assert "JSON_CONTAINS(depends_on, %s)" in sql
    assert params == (json.dumps("dep-1"),)


# ----------------------------------------------------------------------
# Cron locks and purge
# ----------------------------------------------------------------------


async def test_cron_lock_won_on_insert(connected):
    broker, _, cursor = connected
    cursor.rowcount = 1

    assert await broker.acquire_cron_lock("tick@100", ttl=60) is True
    sql, params = cursor.execute.call_args[0]
    assert "aioq_cron_locks" in sql
    assert "expires_at <= UTC_TIMESTAMP(6)" in sql
    assert params == ("tick@100", 60)


async def test_cron_lock_won_when_stealing_an_expired_lock(connected):
    broker, _, cursor = connected
    cursor.rowcount = 2  # MySQL reports 2 for a row it actually changed

    assert await broker.acquire_cron_lock("tick@100", ttl=60) is True


async def test_cron_lock_lost_when_held_by_someone_else(connected):
    broker, _, cursor = connected
    cursor.rowcount = 0  # the IF() guards left the row untouched

    assert await broker.acquire_cron_lock("tick@100", ttl=60) is False


async def test_purge_targets_terminal_statuses(connected):
    broker, _, cursor = connected
    cursor.rowcount = 4

    removed = await broker.purge(older_than=3600)

    assert removed == 4
    sql, params = cursor.execute.call_args[0]
    assert "DELETE FROM aioq_jobs" in sql
    assert set(params[:4]) == {"completed", "failed", "cancelled", "dead"}
    assert params[-1].tzinfo is None  # naive UTC cutoff


async def test_purge_also_clears_expired_cron_locks(connected):
    broker, _, cursor = connected

    await broker.purge(older_than=3600)

    statements = "\n".join(c[0][0] for c in cursor.execute.call_args_list)
    assert "DELETE FROM aioq_cron_locks" in statements


# ----------------------------------------------------------------------
# Workers
# ----------------------------------------------------------------------


async def test_worker_heartbeats_use_utc(connected):
    broker, _, cursor = connected

    await broker.register_worker("w1", ["default"])
    await broker.heartbeat_worker("w1")

    statements = "\n".join(c[0][0] for c in cursor.execute.call_args_list)
    assert "UTC_TIMESTAMP(6)" in statements
    assert "NOW(6)" not in statements


async def test_list_workers_maps_rows(connected):
    now = datetime.now(UTC).replace(tzinfo=None)
    broker, _, cursor = connected
    cursor.fetchall = AsyncMock(
        return_value=[
            {
                "worker_id": "w1",
                "queues": json.dumps(["default"]),
                "registered_at": now,
                "last_heartbeat": now,
            }
        ]
    )

    workers = await broker.list_workers()

    assert workers[0]["worker_id"] == "w1"
    assert workers[0]["queues"] == ["default"]
    assert workers[0]["alive"] is True
