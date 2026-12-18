"""Operations shared by the bundled PostgreSQL and MySQL table layouts."""

from __future__ import annotations

import asyncio
import json
import time
from abc import abstractmethod
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from ...constants import DEQUEUE_TIMEOUT, SQL_POLL_INTERVAL
from ...models import Job, JobStatus
from .base import SQLBroker

# Retries are rescheduled in place via run_at.
RUNNABLE = (JobStatus.pending.value, JobStatus.retrying.value)


class TableBroker(SQLBroker):
    """Common queries for aioq's own tables. Drivers own connections and claims."""

    @staticmethod
    @abstractmethod
    def _placeholder(index: int) -> str:
        """Return the parameter marker for a 1-based position."""

    @staticmethod
    def _timestamp(value: datetime | None) -> datetime | None:
        return value

    @abstractmethod
    async def _execute(self, sql: str, *params: Any) -> int:
        """Execute a write and return the number of affected rows."""

    @abstractmethod
    async def _fetch_rows(
        self, sql: str, params: list[Any] | None = None
    ) -> Sequence[Mapping[str, Any]]:
        """Fetch rows by column name."""

    _on_conflict: str

    def _insert_row(self, job: Job) -> dict[str, Any]:
        return self.job_to_row(job)

    @abstractmethod
    async def _execute_batch(self, sql: str, params: list[tuple[Any, ...]]) -> None:
        """Execute one statement with multiple sets of parameters."""

    @abstractmethod
    async def _claim_one(self, queues: list[str]) -> Mapping[str, Any] | None:
        """Atomically claim at most one due job with FOR UPDATE SKIP LOCKED."""

    async def enqueue(self, job: Job) -> None:
        await self.enqueue_many([job])

    async def enqueue_many(self, jobs: list[Job]) -> None:
        if not jobs:
            return
        for job in jobs:
            await self._check_dependencies(job)

        batch = iter(jobs)
        first = self._insert_row(next(batch))
        columns = ", ".join(first)
        placeholders = ", ".join(self._placeholder(i) for i in range(1, len(first) + 1))
        sql = f"INSERT INTO aioq_jobs ({columns}) VALUES ({placeholders}) {self._on_conflict}"
        if len(jobs) == 1:
            await self._execute(sql, *first.values())
        else:
            params = [tuple(first.values())]
            params.extend(tuple(self._insert_row(job).values()) for job in batch)
            await self._execute_batch(sql, params)

        # A dependency can finish between the first check and the commit.
        for job in jobs:
            if job.status == JobStatus.waiting:
                await self._promote_if_ready(job)

    async def dequeue(self, queues: list[str], timeout: float = DEQUEUE_TIMEOUT) -> Job | None:
        if not queues:
            return None
        deadline = time.monotonic() + timeout
        while True:
            row = await self._claim_one(queues)
            if row is not None:
                return self.row_to_job(row)
            if time.monotonic() + SQL_POLL_INTERVAL >= deadline:
                return None
            await asyncio.sleep(SQL_POLL_INTERVAL)

    async def update_job(self, job: Job) -> None:
        changes = {
            "status": job.status.value,
            "queue": job.queue,
            "retries": job.retries,
            "started_at": self._timestamp(job.started_at),
            "completed_at": self._timestamp(job.completed_at),
            "result": json.dumps(job.result) if job.result is not None else None,
            "error": job.error,
            "worker_id": job.worker_id,
            "run_at": self._timestamp(job.run_at),
        }
        assignments = ", ".join(
            f"{column} = {self._placeholder(i)}" for i, column in enumerate(changes, start=1)
        )
        await self._execute(
            f"UPDATE aioq_jobs SET {assignments} WHERE id = {self._placeholder(len(changes) + 1)}",
            *changes.values(),
            job.id,
        )
        if job.status == JobStatus.completed:
            await self._resolve_dependents(job.id)

    async def retry_job(self, job_id: str) -> bool:
        count = await self._execute(
            f"""
            UPDATE aioq_jobs SET
                status       = 'pending',
                retries      = 0,
                error        = NULL,
                result       = NULL,
                started_at   = NULL,
                completed_at = NULL,
                worker_id    = NULL,
                run_at       = NULL
            WHERE id = {self._placeholder(1)} AND status IN ('failed', 'cancelled')
            """,
            job_id,
        )
        return count == 1

    async def cancel_job(self, job_id: str) -> bool:
        count = await self._execute(
            "UPDATE aioq_jobs SET status = 'cancelled' "
            f"WHERE id = {self._placeholder(1)} AND status IN ('pending', 'retrying', 'waiting')",
            job_id,
        )
        return count == 1

    async def _mark_waiting_as_pending(self, job_id: str) -> None:
        await self._execute(
            f"UPDATE aioq_jobs SET status = 'pending' WHERE id = {self._placeholder(1)} "
            "AND status = 'waiting'",
            job_id,
        )

    async def list_jobs(
        self,
        queue: str | None = None,
        status: JobStatus | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Job]:
        where, params = self.build_filters(queue, status, self._placeholder)
        limit_slot = self._placeholder(len(params) + 1)
        offset_slot = self._placeholder(len(params) + 2)
        rows = await self._fetch_rows(
            f"SELECT * FROM aioq_jobs {where} "
            f"ORDER BY enqueued_at DESC LIMIT {limit_slot} OFFSET {offset_slot}",
            [*params, limit, offset],
        )
        return [self.row_to_job(row) for row in rows]

    async def queue_stats(self) -> dict[str, dict[str, int]]:
        rows = await self._fetch_rows(
            "SELECT queue, status, COUNT(*) AS cnt FROM aioq_jobs GROUP BY queue, status"
        )
        stats: dict[str, dict[str, int]] = {}
        for row in rows:
            stats.setdefault(row["queue"], {})[row["status"]] = int(row["cnt"])
        return stats

    async def deregister_worker(self, worker_id: str) -> None:
        await self._execute(
            f"DELETE FROM aioq_workers WHERE worker_id = {self._placeholder(1)}", worker_id
        )

    async def list_workers(self) -> list[dict]:
        now = time.time()
        rows = await self._fetch_rows("SELECT * FROM aioq_workers")
        return [self.worker_row_to_dict(row, now) for row in rows]
