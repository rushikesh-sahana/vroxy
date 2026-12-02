"""Synchronous entry points for Airflow's channel and video tasks."""
from __future__ import annotations

import logging
import os
import asyncio
import threading
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from urllib.parse import urlparse

from app.database import Database
from app.video_repository import VideoRepository

logger = logging.getLogger(__name__)


def get_channel_urls() -> list[str]:
    """Load and validate the configured YouTube `/videos` channel URLs."""
    raw = os.getenv("VROXY_SCHEDULER_CHANNELS", "").strip()
    if not raw:
        from app.config import config

        raw = config.get("scheduler", "channels", fallback="").strip()
    if not raw:
        raise ValueError("No channels configured in VROXY_SCHEDULER_CHANNELS")

    urls = [line.strip() for line in raw.splitlines() if line.strip()]
    seen: set[str] = set()
    invalid: list[str] = []
    duplicates: list[str] = []
    for url in urls:
        parsed = urlparse(url)
        canonical = f"{parsed.scheme.lower()}://{(parsed.hostname or '').lower()}{parsed.path.rstrip('/').lower()}"
        if (
            parsed.scheme not in {"http", "https"}
            or parsed.hostname not in {"youtube.com", "www.youtube.com", "m.youtube.com"}
            or not parsed.path.rstrip("/").endswith("/videos")
        ):
            invalid.append(url)
        elif canonical in seen:
            duplicates.append(url)
        seen.add(canonical)

    if invalid or duplicates:
        errors = []
        if invalid:
            errors.append(f"invalid channel URL(s): {', '.join(invalid)}")
        if duplicates:
            errors.append(f"duplicate channel URL(s): {', '.join(duplicates)}")
        raise ValueError("; ".join(errors))
    return urls


def _mysql_settings() -> dict[str, str]:
    from app.config import config

    names = {
        "host": ("VROXY_MYSQL_HOST", "127.0.0.1"),
        "port": ("VROXY_MYSQL_PORT", "3306"),
        "database": ("VROXY_MYSQL_DATABASE", "vroxy"),
        "user": ("VROXY_MYSQL_USER", "root"),
        "password": ("VROXY_MYSQL_PASSWORD", "root"),
    }
    mysql_config = config["mysql"]
    settings = {
        key: os.getenv(environment_name) or mysql_config.get(key, default)
        for key, (environment_name, default) in names.items()
    }
    missing = [key for key, value in settings.items() if key != "port" and not value]
    if missing:
        raise RuntimeError(
            "Missing MySQL setting(s) in settings.ini or Airflow environment: "
            + ", ".join(missing)
        )
    return settings


@contextmanager
def _video_repository() -> Iterator[tuple[Database, VideoRepository]]:
    database = Database(settings=_mysql_settings())
    database.connect_sync()
    try:
        yield database, VideoRepository(database)
    finally:
        database.close_sync()


def initialize_video_database() -> None:
    """Ensure the Vroxy schema is initialized before mapped Airflow tasks run."""
    with _video_repository() as (_, repository):
        recovered = repository.recover_stale_in_progress()
        if recovered:
            logger.warning("Recovered %d interrupted video download(s)", recovered)
        logger.info("Vroxy video database initialized")


def discover_today_video_ids(channel_url: str) -> dict[str, object]:
    """Persist today's channel metadata and return compact video IDs for mapping."""
    download_dir = os.getenv("VROXY_DOWNLOAD_DIR")
    if download_dir:
        from app.config import config

        config["server"]["download_dir"] = download_dir
    from app.resolver import discoverTodayVideos

    records = asyncio.run(discoverTodayVideos(channel_url))
    with _video_repository() as (_, repository):
        repository.save_discovered_videos(records)
    logger.info("Discovered %d today's video(s) for %s", len(records), channel_url)
    return {"channel_url": channel_url, "video_ids": [record["video_id"] for record in records]}


def select_downloadable_videos(discovered_by_channel: list[dict[str, object] | None]) -> list[dict[str, str]]:
    """Flatten discovery results and select only pending/failed video rows."""
    refs: list[dict[str, str]] = []
    for result in discovered_by_channel:
        if not result:
            continue
        channel_url = str(result["channel_url"])
        video_ids = [str(video_id) for video_id in result["video_ids"]]
        with _video_repository() as (_, repository):
            refs.extend(repository.get_downloadable_video_refs(video_ids, channel_url))
    return refs


def download_today_video(video_id: str, channel_url: str) -> dict[str, object]:
    """Download and persist one video; Airflow retries this video independently."""
    from app.config import config
    from app.resolver import downloadTodayVideo

    download_dir = os.getenv("VROXY_DOWNLOAD_DIR")
    if download_dir:
        config["server"]["download_dir"] = download_dir
    lease_seconds = max(60, config.getint("scheduler", "lease_seconds", fallback=300))
    owner = f"airflow-{uuid.uuid4().hex}"
    resource_key = f"video:{video_id}"
    with _video_repository() as (_, repository):
        video = repository.get_video(video_id)
        if video is None:
            raise RuntimeError(f"Video {video_id} disappeared after discovery")
        if video["status"] == "downloaded":
            return {"video_id": video_id, "status": "downloaded", "skipped": True}
        if not repository.claim_sync(resource_key, owner, lease_seconds):
            raise RuntimeError(f"Video {video_id} is already being processed by another worker")
        stop_lease_renewal = threading.Event()

        def renew_lease() -> None:
            while not stop_lease_renewal.wait(max(15, lease_seconds // 3)):
                try:
                    repository.renew_sync(owner, lease_seconds)
                except Exception:
                    logger.exception("Failed to renew Airflow lease for video %s", video_id)

        lease_thread = threading.Thread(target=renew_lease, daemon=True)
        lease_thread.start()
        base_record = {
            "video_id": video_id, "source_url": video["source_url"],
            "title": video.get("title"), "channel": video.get("channel"),
            "download_path": None, "file_size": None,
        }
        try:
            # Clear an older failure as soon as this retry begins.
            repository.save_many_sync([{**base_record, "status": "in_progress", "reason": None}])
            result = asyncio.run(downloadTodayVideo({"url": video["source_url"]}, channel_url))
            filepath = result.get("file")
            if not filepath or not os.path.isfile(filepath):
                raise RuntimeError(f"yt-dlp did not produce a verifiable file for {video_id}")
            file_size = os.path.getsize(filepath)
            if file_size <= 0:
                raise RuntimeError(f"Downloaded file is empty for {video_id}: {filepath}")
            repository.save_many_sync([{
                **base_record, "title": result.get("title") or video.get("title"),
                "download_path": filepath, "file_size": file_size,
                "status": "downloaded", "reason": None,
            }])
            return {"video_id": video_id, "status": "downloaded", "download_path": filepath}
        except Exception as exc:
            repository.save_many_sync([{
                **base_record, "status": "failed", "reason": str(exc) or repr(exc),
            }])
            raise
        finally:
            stop_lease_renewal.set()
            lease_thread.join(timeout=5)
            repository.release_sync(resource_key, owner)


def record_download_task_failure(context: dict[str, object]) -> None:
    """Persist Airflow failures that happen outside the downloader's try block."""
    video_ref = context.get("video_ref")
    task_instance = context.get("task_instance") or context.get("ti")
    if not isinstance(video_ref, dict) and task_instance is not None:
        task = context.get("task")
        task_kwargs = getattr(task, "op_kwargs", {})
        video_ref = task_kwargs.get("video_ref") if isinstance(task_kwargs, dict) else None
    if not isinstance(video_ref, dict) and task_instance is not None:
        try:
            refs = task_instance.xcom_pull(task_ids="select_pending_video_tasks")
            map_index = int(task_instance.map_index)
            if isinstance(refs, list) and 0 <= map_index < len(refs):
                video_ref = refs[map_index]
        except Exception:
            logger.exception("Could not resolve video reference in Airflow failure callback")

    if not isinstance(video_ref, dict) or not video_ref.get("video_id"):
        logger.error("Airflow video failure callback has no video_ref; context keys=%s", list(context))
        return

    exception = context.get("exception")
    reason = str(exception).strip() if exception is not None else "Airflow task failed; see task logs"
    if not reason:
        reason = "Airflow task failed; see task logs"
    try:
        with _video_repository() as (_, repository):
            repository.record_failure(str(video_ref["video_id"]), reason)
    except Exception:
        logger.exception("Could not save Airflow failure reason for video %s", video_ref["video_id"])
