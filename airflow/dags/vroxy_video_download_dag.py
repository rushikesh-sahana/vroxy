"""Airflow fan-out for today's videos, with one retryable task per video."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os

from airflow.decorators import dag, task
from airflow.utils.trigger_rule import TriggerRule

CHANNEL_CONCURRENCY = max(1, int(os.getenv("VROXY_SCHEDULER_CHANNEL_CONCURRENCY", "2")))
VIDEO_CONCURRENCY = max(1, int(os.getenv("VROXY_SCHEDULER_VIDEO_CONCURRENCY", "2")))


def record_failed_download(context: dict[str, object]) -> None:
    """Persist failures raised by Airflow outside the downloader callable."""
    from app.workflows.airflow_video_download import record_download_task_failure

    record_download_task_failure(context)


@dag(
    dag_id="vroxy_youtube_video_downloader",
    description="Discover today's channel uploads and download each video as an independent task",
    schedule="*/10 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=CHANNEL_CONCURRENCY + VIDEO_CONCURRENCY + 2,
    default_args={
        "owner": "vroxy",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=20),
    },
    tags=["vroxy", "youtube", "video-download"],
)
def vroxy_youtube_video_downloader():
    """Create mapped Airflow work for each channel and each eligible video."""

    @task(task_id="load_and_validate_channels")
    def load_and_validate_channels() -> list[str]:
        from app.workflows.airflow_video_download import get_channel_urls

        return get_channel_urls()

    @task(task_id="initialize_vroxy_video_database")
    def initialize_vroxy_video_database() -> bool:
        from app.workflows.airflow_video_download import initialize_video_database

        initialize_video_database()
        return True

    @task(
        task_id="discover_today_videos_for_channel",
        max_active_tis_per_dag=CHANNEL_CONCURRENCY,
        execution_timeout=timedelta(minutes=30),
    )
    def discover_channel_videos(channel_url: str) -> dict[str, object]:
        from app.workflows.airflow_video_download import discover_today_video_ids

        return discover_today_video_ids(channel_url)

    @task(task_id="select_pending_video_tasks", trigger_rule=TriggerRule.ALL_DONE)
    def select_pending_video_tasks(
        discovered_by_channel: list[dict[str, object] | None],
    ) -> list[dict[str, str]]:
        from app.workflows.airflow_video_download import select_downloadable_videos

        return select_downloadable_videos(discovered_by_channel)

    @task(
        task_id="download_today_video",
        # The PythonOperator merges mapped keyword arguments into the Jinja
        # context, so reference the actual kwarg here (not task.parameters).
        map_index_template="{{ video_ref['video_id'] }}",
        on_retry_callback=record_failed_download,
        on_failure_callback=record_failed_download,
        pool="vroxy_video_downloads",
        max_active_tis_per_dag=VIDEO_CONCURRENCY,
        execution_timeout=timedelta(hours=2),
    )
    def download_one_video(video_ref: dict[str, str]) -> dict[str, object]:
        from app.workflows.airflow_video_download import download_today_video

        return download_today_video(video_ref["video_id"], video_ref["channel_url"])

    channels = load_and_validate_channels()
    database_ready = initialize_vroxy_video_database()
    discovered = discover_channel_videos.expand(channel_url=channels)
    database_ready >> discovered
    eligible_videos = select_pending_video_tasks(discovered)
    download_one_video.expand(video_ref=eligible_videos)


vroxy_youtube_video_downloader()
