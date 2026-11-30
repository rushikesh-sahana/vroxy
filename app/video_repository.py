"""Persistence operations for video download records."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any, Mapping

from sqlalchemy import and_, case, func, select
from sqlalchemy.dialects.mysql import insert

from app.database import Database
from app.models import videos


class VideoRepository:
    """Reads and writes video records without owning database lifecycle."""

    def __init__(self, database: Database) -> None:
        self._database = database
        self._lock = asyncio.Lock()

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
