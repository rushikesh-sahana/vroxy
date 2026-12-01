"""Persistence operations for video download records."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any, Mapping

from datetime import timedelta

from sqlalchemy import and_, case, func, select, update
from sqlalchemy.dialects.mysql import insert

from app.database import Database
from app.models import download_leases, videos


class VideoRepository:
    """Reads and writes video records without owning database lifecycle."""

    def __init__(self, database: Database) -> None:
        self._database = database
        self._lock = asyncio.Lock()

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

    async def save_many(self, records: list[Mapping[str, Any]]) -> None:
        if records:
            async with self._lock:
                await asyncio.to_thread(self._save_many_sync, records)

    def _save_many_sync(self, records: list[Mapping[str, Any]]) -> None:
        statement = insert(videos).values(list(records))
        statement = statement.on_duplicate_key_update(
            source_url=statement.inserted.source_url,
            title=func.coalesce(statement.inserted.title, videos.c.title),
            channel=func.coalesce(statement.inserted.channel, videos.c.channel),
            download_path=func.coalesce(statement.inserted.download_path, videos.c.download_path),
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
