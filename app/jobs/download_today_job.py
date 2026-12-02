"""
app/jobs/download_today_job.py
───────────────────────────────
Single Responsibility: know *what* to run for the "download today's videos" job.

This class only knows:
  - which channels to poll
  - how to call downloadTodayVideos for each one

It does NOT know when it runs (that's the scheduler's job) or how to
read config (that's loaded once at startup by the factory function below).
"""
from __future__ import annotations

import logging as log
import asyncio
import hashlib
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Protocol
from urllib.parse import quote, urlparse

import multidict

from app.resolver import downloadTodayVideos


class VideoRecordStore(Protocol):
    async def save_many(self, records: list[Mapping[str, Any]]) -> None: ...
    async def claim(self, resource_key: str, owner: str, lease_seconds: int) -> bool: ...
    async def renew(self, owner: str, lease_seconds: int) -> None: ...
    async def release(self, resource_key: str, owner: str) -> None: ...


DownloadToday = Callable[..., Awaitable[dict[str, Any]]]


def _channel_name_from_url(channel_url: str) -> str | None:
    parts = [part for part in urlparse(channel_url).path.split("/") if part]
    if not parts:
        return None
    if parts[0].startswith("@"):
        return parts[0][1:]
    if parts[0] in ("channel", "c", "user") and len(parts) > 1:
        return parts[1]
    return None


class DownloadTodayJob:
    """Downloads today's videos for every configured channel URL."""

    def __init__(
        self,
        channel_urls: Sequence[str],
        repository: VideoRecordStore | None = None,
        downloader: DownloadToday = downloadTodayVideos,
        channel_concurrency: int = 2,
        lease_seconds: int = 300,
        max_retries: int = 2,
        retry_backoff_seconds: int = 15,
    ) -> None:
        if not channel_urls:
            raise ValueError("DownloadTodayJob requires at least one channel URL")
        self._channels = list(channel_urls)
        self._repository = repository
        self._downloader = downloader
        self._channel_concurrency = max(1, channel_concurrency)
        self._lease_seconds = max(30, lease_seconds)
        self._max_retries = max(0, max_retries)
        self._retry_backoff_seconds = max(1, retry_backoff_seconds)

    # ------------------------------------------------------------------
    # Public API — called by IntervalScheduler
    # ------------------------------------------------------------------

    async def __call__(self) -> None:
        """Run channels concurrently, with database leases preventing duplicate work."""
        log.info(f"DownloadTodayJob: starting for {len(self._channels)} channel(s)")
        semaphore = asyncio.Semaphore(self._channel_concurrency)
        await asyncio.gather(*(self._download_limited(url, semaphore) for url in dict.fromkeys(self._channels)))
        log.info("DownloadTodayJob: finished")

    async def run_channel(self, url: str) -> dict[str, Any]:
        """Run the shared today-only channel flow and raise on channel/video failures.

        Airflow uses this public entry point so its channel task executes the same
        yt-dlp filtering, leases, persistence callbacks, and in-run retries as the
        built-in interval scheduler.
        """
        return await self._download_channel(url, raise_errors=True)

    async def _download_limited(self, url: str, semaphore: asyncio.Semaphore) -> None:
        async with semaphore:
            await self._download_channel(url)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _download_channel(
        self, url: str, *, raise_errors: bool = False
    ) -> dict[str, Any]:
        log.info(f"DownloadTodayJob: processing channel → {url}")
        canonical = url.rstrip("/").split("?", 1)[0].lower()
        channel_key = "channel:" + hashlib.sha256(canonical.encode()).hexdigest()
        owner = uuid.uuid4().hex
        if self._repository:
            try:
                claimed = await self._repository.claim(channel_key, owner, self._lease_seconds)
            except Exception:
                log.exception("DownloadTodayJob: could not claim channel %s", url)
                if raise_errors:
                    raise
                return {"url": url, "status": "failed", "reason": "Could not claim channel"}
            if not claimed:
                log.info("DownloadTodayJob: channel already claimed; skipping %s", url)
                return {"url": url, "status": "skipped", "reason": "Channel is already claimed"}
        renew_task = (
            asyncio.create_task(self._renew_leases(owner), name="download-lease-renewal")
            if self._repository else None
        )
        try:
            # downloadTodayVideos expects a Mapping[str, str] query dict
            query: multidict.MultiDict[str] = multidict.MultiDict({"url": url})
            if self._repository:
                loop = asyncio.get_running_loop()

                def persist_outcome(outcome: Mapping[str, Any]) -> None:
                    record = {
                        "video_id": outcome["video_id"],
                        "source_url": f"https://www.youtube.com/watch?v={quote(str(outcome['video_id']), safe='')}",
                        "title": outcome.get("title"),
                        "channel": outcome.get("channel") or _channel_name_from_url(url),
                        "download_path": outcome.get("download_path"),
                        "status": outcome["status"], "reason": outcome.get("reason"),
                    }
                    # yt-dlp invokes its hooks on a worker thread. Commit each
                    # state transition while the event loop remains responsive.
                    asyncio.run_coroutine_threadsafe(
                        self._repository.save_many([record]), loop
                    ).result()
                    if outcome.get("status") != "in_progress":
                        resource = f"video:{outcome['video_id']}"
                        asyncio.run_coroutine_threadsafe(
                            self._repository.release(resource, owner), loop
                        ).result()

                def claim_video(video_id: str) -> bool:
                    resource = f"video:{video_id}"
                    return asyncio.run_coroutine_threadsafe(
                        self._repository.claim(resource, owner, self._lease_seconds), loop
                    ).result()

                result = None
                for attempt in range(self._max_retries + 1):
                    result = await self._downloader(
                        query, on_outcome=persist_outcome, on_candidate=claim_video
                    )
                    failures = [
                        item for item in result.get("outcomes", [])
                        if item.get("status") == "failed"
                    ]
                    if not failures or attempt >= self._max_retries:
                        break
                    delay = self._retry_backoff_seconds * (2 ** attempt)
                    log.warning(
                        "DownloadTodayJob: retrying %d failed video(s) from %s in %ss",
                        len(failures), url, delay,
                    )
                    await asyncio.sleep(delay)
            else:
                result = await self._downloader(query)
            log.info(
                f"DownloadTodayJob: {result['count']} video(s) downloaded "
                f"→ {result.get('download_dir', '')}"
            )
            failures = [
                outcome for outcome in result.get("outcomes", [])
                if outcome.get("status") == "failed"
            ]
            if failures and raise_errors:
                failed_ids = ", ".join(str(item.get("video_id")) for item in failures)
                raise RuntimeError(f"Channel {url} has failed video(s): {failed_ids}")
            return {
                "url": url,
                "status": "partial_failure" if failures else "completed",
                "count": result.get("count", 0),
                "download_dir": result.get("download_dir"),
                "outcomes": result.get("outcomes", []),
            }
        except Exception:
            log.exception(f"DownloadTodayJob: error processing {url} — skipping")
            if raise_errors:
                raise
            return {"url": url, "status": "failed"}
        finally:
            if renew_task:
                renew_task.cancel()
                try:
                    await renew_task
                except asyncio.CancelledError:
                    pass
            if self._repository:
                await self._repository.release(channel_key, owner)

    async def _renew_leases(self, owner: str) -> None:
        while True:
            await asyncio.sleep(max(10, self._lease_seconds // 3))
            try:
                await self._repository.renew(owner, self._lease_seconds)
            except Exception:
                # Keep trying while the download proceeds; lease expiry remains
                # the recovery path if the database is unavailable for too long.
                log.exception("DownloadTodayJob: failed to renew active lease")


# ------------------------------------------------------------------
# Factory: build a DownloadTodayJob from app config
# ------------------------------------------------------------------

def make_download_today_job_from_config(
    config,
    repository: VideoRecordStore | None = None,
    downloader: DownloadToday = downloadTodayVideos,
    channel_concurrency: int | None = None,
    lease_seconds: int | None = None,
    max_retries: int | None = None,
    retry_backoff_seconds: int | None = None,
) -> DownloadTodayJob | None:
    """
    Read [scheduler] channels from config and return a DownloadTodayJob.
    Returns None if no channels are configured (scheduler won't start).

    settings.ini example:
        [scheduler]
        enabled = true
        interval_hours = 1
        channels =
            https://www.youtube.com/@DDnews/videos
            https://www.youtube.com/@AnotherChannel/videos
    """
    raw = config.get("scheduler", "channels", fallback="").strip()
    if not raw:
        return None

    urls = [line.strip() for line in raw.splitlines() if line.strip()]
    if not urls:
        return None

    log.info(f"DownloadTodayJob configured for channels: {urls}")
    concurrency = (
        channel_concurrency
        if channel_concurrency is not None
        else config.getint("scheduler", "channel_concurrency", fallback=2)
    )
    lease = (
        lease_seconds
        if lease_seconds is not None
        else config.getint("scheduler", "lease_seconds", fallback=300)
    )
    retries = (
        max_retries
        if max_retries is not None
        else config.getint("scheduler", "max_retries", fallback=2)
    )
    retry_backoff = (
        retry_backoff_seconds
        if retry_backoff_seconds is not None
        else config.getint("scheduler", "retry_backoff_seconds", fallback=15)
    )
    return DownloadTodayJob(
        channel_urls=urls, repository=repository, downloader=downloader,
        channel_concurrency=concurrency, lease_seconds=lease,
        max_retries=retries, retry_backoff_seconds=retry_backoff,
    )
