"""Database engine lifecycle and schema initialization."""
from __future__ import annotations

import asyncio
from collections.abc import Mapping

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine, URL

from app.config import config
from app.models import metadata


class Database:
    """Owns the SQLAlchemy engine and initializes the application's schema."""

    def __init__(self, settings: Mapping[str, str] | None = None) -> None:
        self._settings = settings or config["mysql"]
        self._engine: Engine | None = None

    @property
    def engine(self) -> Engine:
        if self._engine is None:
            raise RuntimeError("Database is not connected")
        return self._engine

    async def connect(self) -> None:
        await asyncio.to_thread(self._connect_sync)

    def connect_sync(self) -> None:
        """Connect from synchronous worker processes such as Airflow tasks."""
        self._connect_sync()

    def _connect_sync(self) -> None:
        db = self._settings
        url = URL.create(
            "mysql+pymysql",
            username=db["user"],
            password=db["password"],
            host=db["host"],
            port=int(db["port"]),
            database=db["database"],
            query={"charset": "utf8mb4"},
        )
        engine = create_engine(url, pool_pre_ping=True, future=True)
        try:
            metadata.create_all(engine)
            self._add_missing_columns(engine)
        except Exception:
            engine.dispose()
            raise
        self._engine = engine

    @staticmethod
    def _add_missing_columns(engine: Engine) -> None:
        """Apply small additive schema changes to an existing installation."""
        columns = {column["name"] for column in inspect(engine).get_columns("videos")}
        additions = []
        if "title" not in columns:
            additions.append("ADD COLUMN title TEXT NULL")
        if "is_active" not in columns:
            additions.append("ADD COLUMN is_active BOOLEAN NOT NULL DEFAULT TRUE")
        if "file_size" not in columns:
            additions.append("ADD COLUMN file_size BIGINT NULL")
        if additions:
            with engine.begin() as connection:
                connection.execute(text(f"ALTER TABLE videos {', '.join(additions)}"))

        status_column = next(
            column for column in inspect(engine).get_columns("videos")
            if column["name"] == "status"
        )
        status_type = str(status_column["type"]).lower()
        if "'pending'" not in status_type:
            statuses = "'pending','in_progress','downloaded','failed','already_downloaded','skipped_old','skipped_unavailable'"
            with engine.begin() as connection:
                connection.execute(
                    text(f"ALTER TABLE videos MODIFY status ENUM({statuses}) NOT NULL")
                )

    async def close(self) -> None:
        if self._engine is not None:
            engine, self._engine = self._engine, None
            await asyncio.to_thread(engine.dispose)

    def close_sync(self) -> None:
        if self._engine is not None:
            engine, self._engine = self._engine, None
            engine.dispose()
