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
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Protocol
from urllib.parse import quote, urlparse

import multidict

from app.resolver import downloadTodayVideos


class VideoRecordStore(Protocol):
    async def save_many(self, records: list[Mapping[str, Any]]) -> None: ...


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
    ) -> None:
        if not channel_urls:
            raise ValueError("DownloadTodayJob requires at least one channel URL")
        self._channels = list(channel_urls)
        self._repository = repository
        self._downloader = downloader

    # ------------------------------------------------------------------
    # Public API — called by IntervalScheduler
    # ------------------------------------------------------------------

    async def __call__(self) -> None:
        """Run the job: download today's videos for all channels, one at a time."""
        log.info(f"DownloadTodayJob: starting for {len(self._channels)} channel(s)")
        for url in self._channels:
            await self._download_channel(url)
        log.info("DownloadTodayJob: finished")

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _download_channel(self, url: str) -> None:
        log.info(f"DownloadTodayJob: processing channel → {url}")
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

                result = await self._downloader(query, on_outcome=persist_outcome)
            else:
                result = await self._downloader(query)
            log.info(
                f"DownloadTodayJob: {result['count']} video(s) downloaded "
                f"→ {result.get('download_dir', '')}"
            )
        except Exception:
            log.exception(f"DownloadTodayJob: error processing {url} — skipping")


# ------------------------------------------------------------------
# Factory: build a DownloadTodayJob from app config
# ------------------------------------------------------------------

def make_download_today_job_from_config(
    config,
    repository: VideoRecordStore | None = None,
    downloader: DownloadToday = downloadTodayVideos,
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
    return DownloadTodayJob(channel_urls=urls, repository=repository, downloader=downloader)
