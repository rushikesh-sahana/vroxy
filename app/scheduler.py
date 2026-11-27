"""
app/scheduler.py
─────────────────
Single Responsibility: know *when* to run a job.

This module only manages the timing loop — it has no knowledge of
what the job does or which channels it uses. Those details live in
the job class (see app/jobs/download_today_job.py).
"""
from __future__ import annotations

import asyncio
import logging as log
from typing import Awaitable, Callable

JobFunc = Callable[[], Awaitable[None]]


class IntervalScheduler:
    """Runs an async job function repeatedly, every *interval_seconds* seconds.

    Usage
    -----
        scheduler = IntervalScheduler(job_fn=my_job, interval_seconds=3600)
        await scheduler.start()   # fires immediately, then every hour
        ...
        await scheduler.stop()
    """

    def __init__(self, job_fn: JobFunc, interval_seconds: int) -> None:
        if interval_seconds < 1:
            raise ValueError("interval_seconds must be >= 1")
        self._job_fn = job_fn
        self._interval = interval_seconds
        self._task: asyncio.Task | None = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Start the background loop. Safe to call multiple times."""
        if self._task and not self._task.done():
            log.warning("Scheduler already running — ignoring duplicate start()")
            return
        self._task = asyncio.create_task(self._loop(), name="interval-scheduler")
        log.info(
            f"Scheduler started: interval={self._interval}s "
            f"({self._interval / 3600:.2f}h)"
        )

    async def stop(self) -> None:
        """Cancel the background loop gracefully."""
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        log.info("Scheduler stopped.")

    async def run_now(self) -> None:
        """Trigger the job immediately (outside the normal interval). Useful for testing."""
        log.info("Scheduler: running job immediately on demand")
        await self._run_job()

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _loop(self) -> None:
        """Run job immediately on startup, then sleep and repeat."""
        while True:
            await self._run_job()
            log.info(f"Scheduler: next run in {self._interval}s")
            await asyncio.sleep(self._interval)

    async def _run_job(self) -> None:
        try:
            await self._job_fn()
        except asyncio.CancelledError:
            raise  # propagate cancellation
        except Exception:
            log.exception("Scheduler: job raised an unhandled exception — will retry next interval")
