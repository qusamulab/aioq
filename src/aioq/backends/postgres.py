from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from typing import Any

try:
    import asyncpg
except ImportError as e:  # pragma: no cover - depends on install extras
    raise ImportError("asyncpg is required for PostgreSQL broker: pip install asyncpg") from e

from ..constants import CRON_LOCK_TTL
from ..models import Job, JobStatus
from .sql import parse_json_list
from .sql.postgres_schema import INIT_SQL
from .sql.tables import RUNNABLE, TableBroker


class PostgresBroker(TableBroker):
    def __init__(self, dsn: str, min_size: int = 2, max_size: int = 10):
        self.dsn = dsn
        self.min_size = min_size
        self.max_size = max_size
        self._pool: asyncpg.Pool | None = None

    @property
    def pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("Broker not connected. Call connect() first.")
        return self._pool

    async def connect(self) -> None:
        self._pool = await asyncpg.create_pool(
            self.dsn, min_size=self.min_size, max_size=self.max_size
        )
        async with self._pool.acquire() as conn:
            await conn.execute(INIT_SQL)

    async def disconnect(self) -> None:
        if self._pool:
            await self._pool.close()
            self._pool = None

    # ------------------------------------------------------------------
    # Job lifecycle
    # ------------------------------------------------------------------

    @staticmethod
    def _placeholder(index: int) -> str:
        return f"${index}"

    async def _execute(self, sql: str, *params: Any) -> int:
        async with self.pool.acquire() as conn:
            tag = await conn.execute(sql, *params)
        return int(tag.rsplit(" ", 1)[-1])

    async def _fetch_rows(
        self, sql: str, params: list[Any] | None = None
    ) -> Sequence[Mapping[str, Any]]:
        async with self.pool.acquire() as conn:
            return await conn.fetch(sql, *(params or []))

    _on_conflict = """
        ON CONFLICT (id) DO UPDATE SET
            status     = EXCLUDED.status,
            queue      = EXCLUDED.queue,
            retries    = EXCLUDED.retries,
            run_at     = EXCLUDED.run_at,
            priority   = EXCLUDED.priority,
            depends_on = EXCLUDED.depends_on
    """

    async def _execute_batch(self, sql: str, params: list[tuple[Any, ...]]) -> None:
        # asyncpg >= 0.22 executes the entire batch atomically.
        async with self.pool.acquire() as conn:
            await conn.executemany(sql, params)

    async def _claim_one(self, queues: list[str]) -> Mapping[str, Any] | None:
        async with self.pool.acquire() as conn:
            return await conn.fetchrow(
                """
                UPDATE aioq_jobs
                SET status = 'running', started_at = now()
                WHERE id = (
                    SELECT id FROM aioq_jobs
                    WHERE queue = ANY($1::text[])
                      AND status = ANY($2::text[])
                      AND (run_at IS NULL OR run_at <= now())
                    ORDER BY priority DESC, enqueued_at
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                RETURNING *
                """,
                queues,
                list(RUNNABLE),
            )

    async def get_job(self, job_id: str) -> Job | None:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM aioq_jobs WHERE id = $1", job_id)
        return self.row_to_job(row) if row else None

    # ------------------------------------------------------------------
    # Dependencies
    # ------------------------------------------------------------------

    async def _fetch_waiting_dependents(self, job_id: str) -> list[tuple[str, list[str]]]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, depends_on FROM aioq_jobs
                WHERE status = 'waiting' AND depends_on @> $1::jsonb
                """,
                json.dumps([job_id]),
            )
        return [(row["id"], parse_json_list(row["depends_on"])) for row in rows]

    async def _count_completed(self, dep_ids: list[str]) -> int:
        async with self.pool.acquire() as conn:
            return await conn.fetchval(
                "SELECT count(*)::int FROM aioq_jobs "
                "WHERE id = ANY($1::text[]) AND status = 'completed'",
                dep_ids,
            )

    # ------------------------------------------------------------------
    # Workers
    # ------------------------------------------------------------------

    async def register_worker(self, worker_id: str, queues: list[str]) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO aioq_workers (worker_id, queues, registered_at, last_heartbeat)
                VALUES ($1, $2, now(), now())
                ON CONFLICT (worker_id) DO UPDATE SET
                    queues = EXCLUDED.queues,
                    last_heartbeat = now()
                """,
                worker_id,
                json.dumps(queues),
            )

    async def heartbeat_worker(self, worker_id: str) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE aioq_workers SET last_heartbeat = now() WHERE worker_id = $1",
                worker_id,
            )

    # ------------------------------------------------------------------
    # Cron coordination
    # ------------------------------------------------------------------

    async def acquire_cron_lock(self, key: str, ttl: float = CRON_LOCK_TTL) -> bool:
        async with self.pool.acquire() as conn:
            # Reclaim the row if a previous holder expired, otherwise the
            # insert conflicts and nobody fires.
            result = await conn.execute(
                """
                INSERT INTO aioq_cron_locks (lock_key, acquired_at, expires_at)
                VALUES ($1, now(), now() + ($2 || ' seconds')::interval)
                ON CONFLICT (lock_key) DO UPDATE SET
                    acquired_at = now(),
                    expires_at  = now() + ($2 || ' seconds')::interval
                WHERE aioq_cron_locks.expires_at <= now()
                """,
                key,
                str(int(ttl)),
            )
        return result == "INSERT 0 1"

    # ------------------------------------------------------------------
    # Maintenance
    # ------------------------------------------------------------------

    async def purge(
        self,
        older_than: float,
        statuses: Collection[JobStatus] | None = None,
    ) -> int:
        cutoff = self._purge_cutoff(older_than)
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM aioq_cron_locks WHERE expires_at <= now()")
            result = await conn.execute(
                """
                DELETE FROM aioq_jobs
                WHERE status = ANY($1::text[])
                  AND coalesce(completed_at, enqueued_at) <= $2
                """,
                self._purge_statuses(statuses),
                cutoff,
            )
        return int(result.rsplit(" ", 1)[-1])
