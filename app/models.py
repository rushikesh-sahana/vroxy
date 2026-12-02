"""SQLAlchemy table definitions."""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import BigInteger, Boolean, Column, DateTime, Enum, MetaData, String, Table, Text, text

VIDEO_STATUSES = (
    "pending",
    "in_progress",
    "downloaded",
    "failed",
    "already_downloaded",
    "skipped_old",
    "skipped_unavailable",
)

metadata = MetaData()


def _utc_now_naive() -> datetime:
    """MySQL DATETIME stores UTC values without retaining timezone metadata."""
    return datetime.now(timezone.utc).replace(tzinfo=None)

videos = Table(
    "videos",
    metadata,
    Column("video_id", String(32), primary_key=True),
    Column("source_url", Text, nullable=False),
    Column("title", Text, nullable=True),
    Column("channel", String(255), nullable=True),
    Column("download_path", Text, nullable=True),
    Column("file_size", BigInteger, nullable=True),
    Column("status", Enum(*VIDEO_STATUSES, name="video_download_status", native_enum=True), nullable=False),
    Column("reason", Text, nullable=True),
    Column("is_active", Boolean, nullable=False, default=True, server_default=text("1")),
    Column("last_attempt_at", DateTime, nullable=False, default=_utc_now_naive, onupdate=_utc_now_naive),
    Column("created_at", DateTime, nullable=False, default=_utc_now_naive),
    mysql_engine="InnoDB",
    mysql_charset="utf8mb4",
)

# A single lease table coordinates both channels and individual video IDs across
# all server processes. Expired rows are reclaimed in place.
download_leases = Table(
    "download_leases",
    metadata,
    Column("resource_key", String(512), primary_key=True),
    Column("owner", String(64), nullable=False),
    Column("lease_until", DateTime, nullable=False),
    Column("updated_at", DateTime, nullable=False, default=_utc_now_naive),
    mysql_engine="InnoDB",
    mysql_charset="utf8mb4",
)
