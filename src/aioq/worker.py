from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import time
import uuid
from typing import TYPE_CHECKING, Any

from .app import Aioq
from .constants import (
    CRON_TICK_INTERVAL,
    DEFAULT_CONCURRENCY,
    DEFAULT_QUEUE,
    DEQUEUE_TIMEOUT,
    WORKER_HEARTBEAT_INTERVAL,
)
from .execution import JobExecution
from .models import Job

if TYPE_CHECKING:
    from .cron import CronDef
    from .metrics import WorkerMetrics

logger = logging.getLogger("aioq.worker")

# How long to back off when the broker itself is failing, so a worker does not
# spin against a dead Redis at full speed.
_BROKER_ERROR_BACKOFF = 1.0


class Worker:
    """Pulls jobs off the broker and runs them."""

    def __init__(
        self,
        app: Aioq,
        queues: list[str] | None = None,
        concurrency: int = DEFAULT_CONCURRENCY,
        heartbeat_interval: float = WORKER_HEARTBEAT_INTERVAL,
        metrics: WorkerMetrics | None = None,
    ):
        self.app = app
        self.queues = queues or [DEFAULT_QUEUE]
        self.concurrency = concurrency
        self.heartbeat_interval = heartbeat_interval
        self.metrics = metrics
        self.worker_id = str(uuid.uuid4())
        self._semaphore = asyncio.Semaphore(concurrency)
        # Set by stop(), never cleared: a stop requested before run() is
        # scheduled must still be honoured rather than silently lost.
        self._stop_requested = False
        self._jobs: set[asyncio.Task] = set()
        self._cron_tasks: set[asyncio.Task] = set()

    @property
    def is_running(self) -> bool:
        return not self._stop_requested

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def run(self) -> None:
        async with self.app.broker as broker:
            await broker.register_worker(self.worker_id, self.queues)
            try:
                await self._serve()
            finally:
                with contextlib.suppress(Exception):
                    await broker.deregister_worker(self.worker_id)
        logger.info("Worker %s stopped.", self.worker_id)

    async def _serve(self) -> None:
        logger.info(
            "Worker %s started. queues=%s concurrency=%d",
            self.worker_id,
            self.queues,
            self.concurrency,
        )

        self._install_signal_handlers()
        background = [
            asyncio.create_task(self._heartbeat_loop()),
            asyncio.create_task(self._cron_loop()),
        ]

        try:
            await self._main_loop()
        finally:
            for task in background:
                task.cancel()
            await asyncio.gather(*background, return_exceptions=True)
            await self._drain()

    async def _main_loop(self) -> None:
        broker = self.app.broker
        while not self._stop_requested:
            # Take the concurrency slot *before* claiming a job: claiming first
            # would hold a job hostage while we wait for a slot, and with the
            # Redis backend that job is already off the queue.
            await self._semaphore.acquire()
            if self._stop_requested:
                self._semaphore.release()
                break
            try:
                job = await broker.dequeue(self.queues, timeout=DEQUEUE_TIMEOUT)
            except asyncio.CancelledError:
                self._semaphore.release()
                raise
            except Exception:
                self._semaphore.release()
                logger.exception("Failed to dequeue; retrying in %.1fs", _BROKER_ERROR_BACKOFF)
                await asyncio.sleep(_BROKER_ERROR_BACKOFF)
                continue

            if job is None:
                self._semaphore.release()
                # Yield a scheduler turn. Bundled brokers block for `timeout`,
                # but a custom one may return instantly, and without this the
                # loop would spin without ever letting the shutdown check, the
                # heartbeat or the cron loop run.
                await asyncio.sleep(0)
                continue

            task = asyncio.create_task(self._process(job))
            self._jobs.add(task)
            task.add_done_callback(self._on_job_done)

    async def _process(self, job: Job) -> None:
        await JobExecution(self.app, self.worker_id, job, self.metrics).run()

    def _on_job_done(self, task: asyncio.Task) -> None:
        self._jobs.discard(task)
        self._semaphore.release()

    def _install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, self._request_stop)
            except (NotImplementedError, RuntimeError):
                # Windows, or not running in the main thread. The embedding
                # application is responsible for calling stop() itself.
                logger.debug("Cannot install handler for %s in this environment", sig)

    def _request_stop(self) -> None:
        logger.info("Shutdown signal received. Finishing in-flight jobs…")
        self._stop_requested = True

    def stop(self) -> None:
        """Ask the worker to finish in-flight jobs and shut down.

        Safe to call before :meth:`run` — the worker will then start up, drain
        nothing and exit.
        """
        self._request_stop()

    async def _drain(self) -> None:
        """Let in-flight jobs finish, then cancel leftover cron tasks."""
        if self._jobs:
            logger.info("Waiting for %d in-flight jobs to finish…", len(self._jobs))
            await asyncio.gather(*self._jobs, return_exceptions=True)
        if self._cron_tasks:
            for task in list(self._cron_tasks):
                task.cancel()
            await asyncio.gather(*self._cron_tasks, return_exceptions=True)

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            with contextlib.suppress(Exception):
                await self.app.broker.heartbeat_worker(self.worker_id)

    # ------------------------------------------------------------------
    # Cron
    # ------------------------------------------------------------------

    async def _cron_loop(self) -> None:
        """Fire cron tasks at their scheduled times.

        Every worker computes the same occurrence timestamps, then competes for
        a broker-held lock on each one, so an occurrence runs exactly once no
        matter how many workers are up.
        """
        crons = self.app.crons
        if not crons:
            return

        schedule: dict[str, tuple[CronDef, float]] = {
            cron.name: (cron, cron.next_run()) for cron in crons
        }

        while True:
            now = time.time()
            for name, (cron_def, occurrence) in list(schedule.items()):
                if now < occurrence:
                    continue
                schedule[name] = (cron_def, cron_def.next_run(after=occurrence))
                await self._maybe_fire_cron(cron_def, occurrence)
            await asyncio.sleep(CRON_TICK_INTERVAL)

    async def _maybe_fire_cron(self, cron_def: CronDef, occurrence: float) -> None:
        try:
            won = await self.app.broker.acquire_cron_lock(cron_def.lock_key(occurrence))
        except Exception:
            logger.exception("Could not acquire cron lock for %s; skipping", cron_def.name)
            return

        if not won:
            logger.debug("Cron %s already claimed by another worker", cron_def.name)
            return

        logger.info("Firing cron task: %s", cron_def.name)
        task = asyncio.create_task(self._run_cron(cron_def))
        self._cron_tasks.add(task)
        task.add_done_callback(self._cron_tasks.discard)

    async def _run_cron(self, cron_def: CronDef) -> None:
        ctx: dict[str, Any] = {
            "worker_id": self.worker_id,
            "broker": self.app.broker,
            "cron": cron_def.name,
        }
        try:
            await cron_def(ctx)
        except Exception:
            logger.exception("Cron task %s failed", cron_def.name)
