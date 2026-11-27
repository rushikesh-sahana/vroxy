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
from typing import Sequence

import multidict

from app.resolver import downloadTodayVideos


class DownloadTodayJob:
    """Downloads today's videos for every configured channel URL."""

    def __init__(self, channel_urls: Sequence[str]) -> None:
        if not channel_urls:
            raise ValueError("DownloadTodayJob requires at least one channel URL")
        self._channels = list(channel_urls)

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
            result = await downloadTodayVideos(query)
            log.info(
                f"DownloadTodayJob: {result['count']} video(s) downloaded "
                f"→ {result.get('download_dir', '')}"
            )
        except Exception:
            log.exception(f"DownloadTodayJob: error processing {url} — skipping")


# ------------------------------------------------------------------
# Factory: build a DownloadTodayJob from app config
# ------------------------------------------------------------------

def make_download_today_job_from_config(config) -> DownloadTodayJob | None:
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
    return DownloadTodayJob(channel_urls=urls)
