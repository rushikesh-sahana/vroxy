"""Persistence operations for video download records."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from sqlalchemy import and_, case, func, select, update
from sqlalchemy.dialects.mysql import insert

from app.database import Database
from app.models import download_leases, videos


class VideoRepository:
    """Reads and writes video records without owning database lifecycle."""

    def __init__(self, database: Database) -> None:
        self._database = database
        self._lock = asyncio.Lock()

    def save_discovered_videos(self, records: list[Mapping[str, Any]]) -> None:
        """Insert newly discovered videos without resetting an existing status."""
        if not records:
            return
        statement = insert(videos).values(list(records))
        statement = statement.on_duplicate_key_update(
            source_url=statement.inserted.source_url,
            title=func.coalesce(statement.inserted.title, videos.c.title),
            channel=func.coalesce(statement.inserted.channel, videos.c.channel),
        )
        with self._database.engine.begin() as connection:
            connection.execute(statement)

    def get_downloadable_video_refs(
        self, candidate_ids: list[str], channel_url: str
    ) -> list[dict[str, str]]:
        """Return only candidate videos still pending or failed in MySQL."""
        if not candidate_ids:
            return []
        with self._database.engine.connect() as connection:
            rows = connection.execute(
                select(videos.c.video_id).where(
                    and_(videos.c.video_id.in_(candidate_ids), videos.c.status.in_(("pending", "failed")))
                )
            ).scalars().all()
        return [{"video_id": str(video_id), "channel_url": channel_url} for video_id in rows]

    def get_video(self, video_id: str) -> dict[str, Any] | None:
        with self._database.engine.connect() as connection:
            row = connection.execute(
                select(videos).where(videos.c.video_id == video_id)
            ).mappings().first()
        return dict(row) if row else None

    def record_failure(self, video_id: str, reason: str) -> None:
        """Persist a task-level failure without replacing a completed download."""
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        with self._database.engine.begin() as connection:
            active_lease = connection.execute(
                select(download_leases.c.lease_until).where(
                    download_leases.c.resource_key == f"video:{video_id}"
                ).with_for_update()
            ).scalar_one_or_none()
            if active_lease is not None and active_lease > now:
                # Another worker still owns this video; don't overwrite its state.
                return
            connection.execute(
                update(videos).where(
                    and_(videos.c.video_id == video_id, videos.c.status != "downloaded")
                ).values(status="failed", reason=reason, last_attempt_at=now)
            )

    def claim_sync(self, resource_key: str, owner: str, lease_seconds: int) -> bool:
        return self._claim_sync(resource_key, owner, lease_seconds)

    def release_sync(self, resource_key: str, owner: str) -> None:
        self._release_sync(resource_key, owner)

    def renew_sync(self, owner: str, lease_seconds: int) -> None:
        self._renew_sync(owner, lease_seconds)

    async def claim(self, resource_key: str, owner: str, lease_seconds: int) -> bool:
        """Atomically claim a channel/video lease across processes."""
        return await asyncio.to_thread(self._claim_sync, resource_key, owner, lease_seconds)

    def _claim_sync(self, resource_key: str, owner: str, lease_seconds: int) -> bool:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        with self._database.engine.begin() as connection:
            connection.execute(
                insert(download_leases).values(
                    resource_key=resource_key, owner=owner,
                    lease_until=now, updated_at=now,
                ).prefix_with("IGNORE")
            )
            row = connection.execute(
                select(download_leases.c.owner, download_leases.c.lease_until)
                .where(download_leases.c.resource_key == resource_key)
                .with_for_update()
            ).first()
            if row is None or (row.owner != owner and row.lease_until > now):
                return False
            connection.execute(
                update(download_leases).where(
                    download_leases.c.resource_key == resource_key
                ).values(owner=owner, lease_until=now + timedelta(seconds=lease_seconds), updated_at=now)
            )
            return True

    async def renew(self, owner: str, lease_seconds: int) -> None:
        await asyncio.to_thread(self._renew_sync, owner, lease_seconds)

    def _renew_sync(self, owner: str, lease_seconds: int) -> None:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        with self._database.engine.begin() as connection:
            connection.execute(
                update(download_leases).where(download_leases.c.owner == owner).values(
                    lease_until=now + timedelta(seconds=lease_seconds), updated_at=now
                )
            )

    async def release(self, resource_key: str, owner: str) -> None:
        await asyncio.to_thread(self._release_sync, resource_key, owner)

    def _release_sync(self, resource_key: str, owner: str) -> None:
        with self._database.engine.begin() as connection:
            connection.execute(
                download_leases.delete().where(
                    and_(download_leases.c.resource_key == resource_key,
                         download_leases.c.owner == owner)
                )
            )

    def recover_stale_in_progress(self, stale_after_seconds: int = 600) -> int:
        """Mark interrupted work failed only after its distributed lease expires."""
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        stale_before = now - timedelta(seconds=max(60, stale_after_seconds))
        recovered = 0
        with self._database.engine.begin() as connection:
            video_ids = connection.execute(
                select(videos.c.video_id).where(
                    and_(videos.c.status == "in_progress", videos.c.last_attempt_at < stale_before)
                )
            ).scalars().all()
            for video_id in video_ids:
                lease = connection.execute(
                    select(download_leases.c.lease_until).where(
                        download_leases.c.resource_key == f"video:{video_id}"
                    )
                ).scalar_one_or_none()
                if lease is not None and lease > now:
                    continue
                result = connection.execute(
                    update(videos).where(
                        and_(
                            videos.c.video_id == video_id,
                            videos.c.status == "in_progress",
                            videos.c.last_attempt_at < stale_before,
                        )
                    ).values(
                        status="failed",
                        reason="Download interrupted; retrying after expired lease",
                        last_attempt_at=now,
                    )
                )
                recovered += result.rowcount or 0
        return recovered

    async def save_many(self, records: list[Mapping[str, Any]]) -> None:
        if records:
            async with self._lock:
                await asyncio.to_thread(self._save_many_sync, records)

    def save_many_sync(self, records: list[Mapping[str, Any]]) -> None:
        """Persist records directly from a synchronous Airflow task process."""
        if records:
            self._save_many_sync(records)

    def _save_many_sync(self, records: list[Mapping[str, Any]]) -> None:
        statement = insert(videos).values(list(records))
        statement = statement.on_duplicate_key_update(
            source_url=statement.inserted.source_url,
            title=func.coalesce(statement.inserted.title, videos.c.title),
            channel=func.coalesce(statement.inserted.channel, videos.c.channel),
            download_path=func.coalesce(statement.inserted.download_path, videos.c.download_path),
            file_size=func.coalesce(statement.inserted.file_size, videos.c.file_size),
            status=case(
                (
                    and_(
                        videos.c.status == "downloaded",
                        statement.inserted.status == "already_downloaded",
                    ),
                    videos.c.status,
                ),
                else_=statement.inserted.status,
            ),
            reason=case(
                (
                    and_(
                        videos.c.status == "downloaded",
                        statement.inserted.status == "already_downloaded",
                    ),
                    videos.c.reason,
                ),
                else_=statement.inserted.reason,
            ),
            last_attempt_at=datetime.now(timezone.utc).replace(tzinfo=None),
        )
        with self._database.engine.begin() as connection:
            connection.execute(statement)

    async def list_videos(self, limit: int = 100) -> list[dict[str, Any]]:
        async with self._lock:
            return await asyncio.to_thread(self._list_sync, limit)

    def _list_sync(self, limit: int) -> list[dict[str, Any]]:
        with self._database.engine.connect() as connection:
            rows = connection.execute(
                select(videos).order_by(videos.c.last_attempt_at.desc()).limit(limit)
            ).mappings().all()
        result = []
        for row in rows:
            item = {}
            for key, value in row.items():
                if isinstance(value, datetime):
                    # MySQL DATETIME has no timezone metadata; application values
                    # are stored as UTC and serialized with an explicit Z suffix.
                    value = value.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
                item[key] = value
            result.append(item)
        return result
