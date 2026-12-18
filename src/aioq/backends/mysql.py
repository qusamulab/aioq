from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

try:
    import aiomysql
except ImportError as e:  # pragma: no cover - depends on install extras
    raise ImportError("aiomysql is required for MySQL broker: pip install aiomysql") from e

from ..constants import CRON_LOCK_TTL
from ..models import Job, JobStatus
from .sql import mysql_schema, parse_json_list
from .sql.tables import RUNNABLE, TableBroker


class MySQLBroker(TableBroker):
    def __init__(
        self,
        host: str = "localhost",
        port: int = 3306,
        user: str = "root",
        password: str = "",
        db: str = "aioq",
        min_size: int = 2,
        max_size: int = 10,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.db = db
        self.min_size = min_size
        self.max_size = max_size
        self._pool: aiomysql.Pool | None = None

    @property
    def pool(self) -> aiomysql.Pool:
        if self._pool is None:
            raise RuntimeError("Broker not connected. Call connect() first.")
        return self._pool

    async def connect(self) -> None:
        self._pool = await aiomysql.create_pool(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password,
            db=self.db,
            minsize=self.min_size,
            maxsize=self.max_size,
            autocommit=True,
        )
        async with self._pool.acquire() as conn, conn.cursor() as cur:
            await mysql_schema.initialize(cur)

    async def disconnect(self) -> None:
        if self._pool:
            self._pool.close()
            await self._pool.wait_closed()
            self._pool = None

    # ------------------------------------------------------------------
    # Job lifecycle
    # ------------------------------------------------------------------

    @staticmethod
    def _placeholder(index: int) -> str:
        return "%s"

    @staticmethod
    def _timestamp(value: datetime | None) -> datetime | None:
        """Convert an aware datetime to naive UTC for storage."""
        if value is None:
            return None
        return value.astimezone(UTC).replace(tzinfo=None) if value.tzinfo else value

    async def _execute(self, sql: str, *params: Any) -> int:
        async with self.pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute(sql, params)
            return cur.rowcount

    async def _fetch_rows(
        self, sql: str, params: list[Any] | None = None
    ) -> Sequence[Mapping[str, Any]]:
        async with self.pool.acquire() as conn, conn.cursor(aiomysql.DictCursor) as cur:
            await cur.execute(sql, params)
            return await cur.fetchall()

    _on_conflict = """
        ON DUPLICATE KEY UPDATE
            status = VALUES(status),
            queue = VALUES(queue),
            retries = VALUES(retries),
            run_at = VALUES(run_at),
            priority = VALUES(priority),
            depends_on = VALUES(depends_on)
    """

    def _insert_row(self, job: Job) -> dict[str, Any]:
        row = self.job_to_row(job)
        row["enqueued_at"] = self._timestamp(job.enqueued_at)
        row["run_at"] = self._timestamp(job.run_at)
        row["retry_backoff"] = int(job.retry_backoff)
        row["save_result"] = int(job.save_result)
        return row

    async def _execute_batch(self, sql: str, params: list[tuple[Any, ...]]) -> None:
        async with self.pool.acquire() as conn, conn.cursor() as cur:
            await cur.executemany(sql, params)

    async def _claim_one(self, queues: list[str]) -> Mapping[str, Any] | None:
        """Lock, claim and read back one runnable row inside a transaction."""
        queue_slots = ", ".join(["%s"] * len(queues))
        status_slots = ", ".join(["%s"] * len(RUNNABLE))
        select_sql = f"""
            SELECT id FROM aioq_jobs
            WHERE queue IN ({queue_slots})
              AND status IN ({status_slots})
              AND (run_at IS NULL OR run_at <= UTC_TIMESTAMP(6))
            ORDER BY priority DESC, enqueued_at
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        """
        params = (*queues, *RUNNABLE)

        async with self.pool.acquire() as conn:
            await conn.begin()
            try:
                async with conn.cursor(aiomysql.DictCursor) as cur:
                    await cur.execute(select_sql, params)
                    row = await cur.fetchone()
                    if row is None:
                        await conn.rollback()
                        return None
                    await cur.execute(
                        "UPDATE aioq_jobs SET status = 'running', "
                        "started_at = UTC_TIMESTAMP(6) WHERE id = %s",
                        (row["id"],),
                    )
                    await cur.execute("SELECT * FROM aioq_jobs WHERE id = %s", (row["id"],))
                    claimed = await cur.fetchone()
                await conn.commit()
                return claimed
            except BaseException:
                await conn.rollback()
                raise

    async def get_job(self, job_id: str) -> Job | None:
        async with self.pool.acquire() as conn, conn.cursor(aiomysql.DictCursor) as cur:
            await cur.execute("SELECT * FROM aioq_jobs WHERE id = %s", (job_id,))
            row = await cur.fetchone()
        return self.row_to_job(row) if row else None

    # ------------------------------------------------------------------
    # Dependencies
    # ------------------------------------------------------------------

    async def _fetch_waiting_dependents(self, job_id: str) -> list[tuple[str, list[str]]]:
        async with self.pool.acquire() as conn, conn.cursor(aiomysql.DictCursor) as cur:
            await cur.execute(
                "SELECT id, depends_on FROM aioq_jobs "
                "WHERE status = 'waiting' AND JSON_CONTAINS(depends_on, %s)",
                (json.dumps(job_id),),
            )
            rows = await cur.fetchall()
        return [(row["id"], parse_json_list(row["depends_on"])) for row in rows]

    async def _count_completed(self, dep_ids: list[str]) -> int:
        slots = ", ".join(["%s"] * len(dep_ids))
        async with self.pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute(
                f"SELECT COUNT(*) FROM aioq_jobs WHERE id IN ({slots}) AND status = 'completed'",
                dep_ids,
            )
            (count,) = await cur.fetchone()
        return int(count)

    # ------------------------------------------------------------------
    # Workers
    # ------------------------------------------------------------------

    async def register_worker(self, worker_id: str, queues: list[str]) -> None:
        async with self.pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO aioq_workers (worker_id, queues, registered_at, last_heartbeat)
                VALUES (%s, %s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))
                ON DUPLICATE KEY UPDATE
                    queues = VALUES(queues),
                    last_heartbeat = UTC_TIMESTAMP(6)
                """,
                (worker_id, json.dumps(queues)),
            )

    async def heartbeat_worker(self, worker_id: str) -> None:
        async with self.pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute(
                "UPDATE aioq_workers SET last_heartbeat = UTC_TIMESTAMP(6) WHERE worker_id = %s",
                (worker_id,),
            )

    # ------------------------------------------------------------------
    # Cron coordination
    # ------------------------------------------------------------------

    async def acquire_cron_lock(self, key: str, ttl: float = CRON_LOCK_TTL) -> bool:
        # MySQL cannot put a WHERE on ON DUPLICATE KEY UPDATE, so the guard goes
        # in the assignments: an unexpired lock keeps its values, leaving
        # rowcount at 0, which tells us somebody else holds it.
        async with self.pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO aioq_cron_locks (lock_key, acquired_at, expires_at)
                VALUES (%s, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6) + INTERVAL %s SECOND)
                ON DUPLICATE KEY UPDATE
                    acquired_at = IF(expires_at <= UTC_TIMESTAMP(6),
                                     UTC_TIMESTAMP(6), acquired_at),
                    expires_at  = IF(expires_at <= UTC_TIMESTAMP(6),
                                     VALUES(expires_at), expires_at)
                """,
                (key, int(ttl)),
            )
            return cur.rowcount in (1, 2)

    # ------------------------------------------------------------------
    # Maintenance
    # ------------------------------------------------------------------

    async def purge(
        self,
        older_than: float,
        statuses: Collection[JobStatus] | None = None,
    ) -> int:
        cutoff = self._timestamp(self._purge_cutoff(older_than))
        status_values = self._purge_statuses(statuses)
        slots = ", ".join(["%s"] * len(status_values))

        async with self.pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute(
                "DELETE FROM aioq_cron_locks WHERE expires_at <= UTC_TIMESTAMP(6)",
            )
            if not status_values:
                return 0
            await cur.execute(
                f"DELETE FROM aioq_jobs WHERE status IN ({slots}) "
                "AND COALESCE(completed_at, enqueued_at) <= %s",
                (*status_values, cutoff),
            )
            return cur.rowcount
