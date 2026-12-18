"""Run one job attempt, including its hooks, metrics and outcome."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from .app import Aioq
from .exceptions import JobTimeoutError, UnknownTaskError
from .models import Job, JobStatus
from .retry import compute_retry_delay
from .task import TaskDef

if TYPE_CHECKING:
    from .metrics import WorkerMetrics

logger = logging.getLogger("aioq.worker")


@dataclass(slots=True)
class JobExecution:
    app: Aioq
    worker_id: str
    job: Job
    metrics: WorkerMetrics | None

    async def run(self) -> None:
        job = self.job
        task_def = self.app.get_task(job.task_name)
        if task_def is None:
            logger.error("Unknown task: %s — marking job %s as failed", job.task_name, job.id)
            await self._fail(UnknownTaskError(f"Unknown task: {job.task_name}"))
            return

        # A job can be cancelled after it was claimed but before it starts.
        fresh = await self.app.broker.get_job(job.id)
        if fresh is not None and fresh.status == JobStatus.cancelled:
            logger.info("Job %s was cancelled before execution, skipping", job.id)
            return

        job.status = JobStatus.running
        job.started_at = datetime.now(UTC)
        job.worker_id = self.worker_id
        job.error = None
        await self.app.broker.update_job(job)
        await self.app.hooks.emit("on_start", job)
        if self.metrics:
            self.metrics.record_start(job)

        started = time.monotonic()
        try:
            result = await self._invoke(task_def)
        except Exception as exc:
            await self._handle_failure(exc)
        else:
            await self._handle_success(result)
        finally:
            if self.metrics:
                self.metrics.record_finish(job, time.monotonic() - started)

    async def _invoke(self, task_def: TaskDef) -> Any:
        """Run the task function, enforcing its timeout if it has one."""
        job = self.job
        ctx: dict[str, Any] = {
            "worker_id": self.worker_id,
            "job_id": job.id,
            "job": job,
            "broker": self.app.broker,
        }
        coro = task_def(ctx, *job.args, **job.kwargs)
        if job.timeout is None:
            return await coro
        try:
            return await asyncio.wait_for(coro, job.timeout)
        except TimeoutError as exc:
            raise JobTimeoutError(f"Job exceeded its {job.timeout}s timeout") from exc

    async def _handle_success(self, result: Any) -> None:
        job = self.job
        job.status = JobStatus.completed
        job.completed_at = datetime.now(UTC)
        if job.save_result:
            job.result = result
        await self.app.broker.update_job(job)
        logger.info("Job %s (%s) completed", job.id, job.task_name)
        await self.app.hooks.emit("on_success", job, result)

    async def _handle_failure(self, exc: Exception) -> None:
        job = self.job
        logger.exception("Job %s (%s) failed: %s", job.id, job.task_name, exc)
        if job.retries < job.max_retries:
            await self._schedule_retry(exc)
        elif job.dead_letter_queue:
            await self._move_to_dlq(exc)
        else:
            await self._fail(exc)

    async def _schedule_retry(self, exc: Exception) -> None:
        """Re-queue the job as deferred instead of sleeping on it.

        Sleeping would pin a concurrency slot for the whole backoff, which with
        exponential backoff can be minutes of idle capacity.
        """
        job = self.job
        job.retries += 1
        job.status = JobStatus.retrying
        job.error = str(exc)
        delay = compute_retry_delay(
            job.retry_delay,
            job.retries,
            backoff=job.retry_backoff,
            backoff_max=job.retry_backoff_max,
        )
        job.run_at = datetime.now(UTC) + timedelta(seconds=delay) if delay > 0 else None
        job.started_at = None
        job.worker_id = None

        await self.app.broker.enqueue(job)
        logger.info(
            "Job %s re-enqueued in %.1fs (attempt %d/%d)",
            job.id,
            delay,
            job.retries,
            job.max_retries,
        )
        if self.metrics:
            self.metrics.record_retry(job)
        await self.app.hooks.emit("on_retry", job, exc)

    async def _move_to_dlq(self, exc: Exception) -> None:
        job = self.job
        job.status = JobStatus.dead
        job.error = str(exc)
        job.completed_at = datetime.now(UTC)
        job.queue = job.dead_letter_queue or job.queue
        await self.app.broker.update_job(job)
        logger.info(
            "Job %s (%s) moved to DLQ %s after exhausting retries",
            job.id,
            job.task_name,
            job.queue,
        )
        await self.app.hooks.emit("on_dead", job, exc)

    async def _fail(self, exc: BaseException) -> None:
        job = self.job
        job.status = JobStatus.failed
        job.error = str(exc)
        job.completed_at = datetime.now(UTC)
        await self.app.broker.update_job(job)
        await self.app.hooks.emit("on_failure", job, exc)
