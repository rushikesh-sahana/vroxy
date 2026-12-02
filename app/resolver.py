from __future__ import unicode_literals
import asyncio
from asyncio import sleep
from datetime import datetime
import logging as log
import os
import random
import re
import time
from typing import Any, Mapping, Optional
from urllib.parse import unquote, urlparse

from yt_dlp import YoutubeDL
from yt_dlp.utils import DownloadError, RejectedVideoReached, match_filter_func

from app.config import config
from app.exceptions import (
    Error400BadRequest,
    Error403Whitelist,
    Error408Timeout,
)
from app.normalize import normalizeUrl
from app.whitelist import DomainWhitelist, load_list


def get_download_dir() -> str:
    """Return the absolute path to the download directory and ensure it exists."""
    configured = config["server"].get("download_dir", "download") or "download"
    download_dir = os.path.abspath(configured)
    os.makedirs(download_dir, exist_ok=True)
    return download_dir


DOWNLOAD_DIR = get_download_dir()

mode_map = {
    # default
    "0": 0,
    # avhigh
    "1": 1,
    # avlow
    "2": 2,
    # hqvidcompat
    "3": 3,
    # hqvidbest
    "4": 4,
}
sort_opts = {
    # decent sized media with audio+video, generally compatible with all platforms
    0: ["proto:https", "hasvid", "hasaud", "res:1440"],
    # sort preferring audio+video with the highest quality
    1: ["hasvid", "hasaud", "res"],
    # sort preferring audio+video with the lowest quality
    2: ["hasvid", "hasaud", "+res"],
    # sort preferring highest quality with priority on VP9 codec for platform compatibility
    3: ["codec:vp9", "hasvid", "res"],
    # sort preferring highest quality without concern for codec or audio
    4: ["hasvid", "res"],
}
expire_regex = re.compile(r"exp(?:ir(?:es?|ation))?=(\d+)")
nextGCTime = time.time() + 3600
cache_map = {}
domain_whitelist: Optional[DomainWhitelist] = None

if wl_path := config["server"]["whitelist"]:
    domain_whitelist = load_list(wl_path)


class Item:
    def __init__(self, url: str, sort: Optional[list[str]]):
        self.original_url = url
        self.hostname = urlparse(url).hostname
        self.resolved_url: Optional[str] = None
        self.resolved_id: Optional[str] = None
        self.resolved_format: Optional[str] = None
        self.sort = sort
        self.expiry: float = 0
        self.lastAccess: float = 0
        self.processing = True

    def resolve(self, f: dict[str, Any]) -> None:
        if self.sort and f.get("formats"):
            f = f["formats"][-1]
        elif "url" not in f and f.get("requested_formats"):
            f = f["requested_formats"][0]
        self.resolved_url = f["url"]
        self.resolved_id = f["format_id"]
        self.resolved_format = f["format"]
        self.expiry = self.extractExpiry()
        self.processing = False

    def extractExpiry(self) -> float:
        p = expire_regex.search(self.resolved_url or "")
        if p is not None:
            return int(p.group(1))
        return time.time() + 600  # default to 10 minute


class PoolCount:
    def __init__(self):
        self.count = 0

    def add(self):
        self.count += 1

    def remove(self):
        self.count -= 1


pool_max = config.getint("ytdl", "pool_size", fallback=10)
pool = PoolCount()


def _purge_expired_cache(cur_time: float) -> None:
    global nextGCTime
    if cur_time <= nextGCTime:
        return
    nextGCTime = cur_time + 3600
    purge = [
        cache_id
        for cache_id, cache_item in cache_map.items()
        if cache_item.lastAccess + 3600 < cur_time or cache_item.expiry < cur_time
    ]
    for purge_id in purge:
        del cache_map[purge_id]


def _build_ytdl_options(
    raw_url: Optional[str],
    query: Mapping[str, str],
    *,
    download: bool,
) -> tuple[str, dict[str, Any], Optional[list[str]], str]:
    if not raw_url:
        raise Error400BadRequest

    url = normalizeUrl(raw_url)
    if domain_whitelist and not domain_whitelist.allows(url):
        raise Error403Whitelist

    mode_key = query.get("m") or "0"
    if mode_key not in mode_map:
        raise Error400BadRequest
    mode = mode_map[mode_key]

    ytdl_opts: dict[str, Any] = {"quiet": True}
    if download:
        download_dir = get_download_dir()
        ytdl_opts["noplaylist"] = True
        ytdl_opts["outtmpl"] = os.path.join(
            download_dir, "%(title)s [%(id)s].%(ext)s"
        )

    fid = query.get("f")
    host = urlparse(url).hostname or ""
    if fid:
        ytdl_opts["format"] = fid
        cache_id = fid
        sort = None
    else:
        s = query.get("s")
        sort = s.replace(" ", "").split(",") if s else list(sort_opts[mode])
        if "vimeo" in host:
            sort.append("proto:m3u8_native")
        ytdl_opts["format_sort"] = sort
        cache_id = ",".join(sort)

    return url, ytdl_opts, sort, cache_id


def _resolve_downloaded_filepath(ytdl: YoutubeDL, info: dict[str, Any]) -> str:
    requested = info.get("requested_downloads") or []
    if requested and requested[0].get("filepath"):
        return requested[0]["filepath"]
    return info.get("_filename") or ytdl.prepare_filename(info)


def _extract_sync(
    url: str, ytdl_opts: dict[str, Any], download: bool
) -> tuple[dict[str, Any], str]:
    with YoutubeDL(ytdl_opts) as ytdl:
        info = ytdl.extract_info(url, download=download)
        filepath = _resolve_downloaded_filepath(ytdl, info) if download else ""
        return info, filepath


async def _wait_for_pool_slot(rid: int, timeout_seconds: float = 30.0) -> None:
    timeout = time.time() + timeout_seconds
    while pool.count >= pool_max:
        if time.time() > timeout:
            log.info(
                f"[{rid}] Request timed out waiting for pool slot ({pool.count})"
            )
            raise Error408Timeout
        await sleep(1)


async def _run_ytdl(
    rid: int, url: str, ytdl_opts: dict[str, Any], *, download: bool
) -> tuple[dict[str, Any], str]:
    await _wait_for_pool_slot(rid)
    pool.add()
    try:
        return await asyncio.to_thread(_extract_sync, url, ytdl_opts, download)
    except DownloadError as e:
        log.error(str(e))
        # Keep yt-dlp's actionable failure detail for Airflow status/retry logs.
        raise Error400BadRequest(f"yt-dlp download failed: {e}") from e
    except Exception as e:
        log.debug("Unexpected error happened with YTDL")
        log.debug(str(e))
        raise
    finally:
        # Always release the pool slot, even if extraction fails.
        pool.remove()


async def resolveUrl(query: Mapping[str, str]) -> str:
    rid = random.getrandbits(16)
    cur_time = time.time()
    _purge_expired_cache(cur_time)

    url, ytdl_opts, sort, cache_id = _build_ytdl_options(
        query.get("url") or query.get("u"), query, download=True
    )

    _id = f"{cache_id}~{url}"
    if _id in cache_map:
        item = cache_map[_id]
        if item.expiry < cur_time:
            log.debug(f"[{rid}] Cache expired")
            del cache_map[_id]
        else:
            # Wait until the in-flight request resolves, then reuse its cached URL.
            while item.processing:
                await sleep(1)
            log.info(f"[{rid}] Resolving '{cache_id}' for url: {url}")
            log.info(f"[{rid}] Cache hit. Using cached url.")
            log.debug(f"[{rid}] {item.resolved_url}")
            item.lastAccess = time.time()
            return item.resolved_url or ""

    cache_map[_id] = item = Item(url, sort)
    try:
        log.info(f"[{rid}] Resolving '{cache_id}' for url: {url}")
        log.info(f"[{rid}] Fetching fresh info and downloading to {get_download_dir()}")
        result, filepath = await _run_ytdl(rid, url, ytdl_opts, download=True)
        item.resolve(result)
    except Exception:
        cache_map.pop(_id, None)
        raise

    log.debug(f"[{rid}] {item.resolved_url} (saved to {filepath})")
    log.info(
        f"[{rid}] {item.resolved_format} expires in {item.expiry - time.time()} seconds"
    )
    item.lastAccess = time.time()
    return item.resolved_url or ""


async def _download_video_with_info(
    query: Mapping[str, str],
) -> tuple[str, str, dict[str, Any]]:
    rid = random.getrandbits(16)
    url, ytdl_opts, _, _ = _build_ytdl_options(
        query.get("url") or query.get("u"), query, download=True
    )
    log.info(f"[{rid}] Downloading {url} into {get_download_dir()}")
    info, filepath = await _run_ytdl(rid, url, ytdl_opts, download=True)
    log.info(f"[{rid}] Saved to {filepath}")
    return url, filepath, info


async def downloadVideo(query: Mapping[str, str]) -> str:
    """Downloads the video into the download folder and returns the saved file path."""
    _, filepath, _ = await _download_video_with_info(query)
    return filepath


async def downloadVideos(
    urls: list[str], params: Mapping[str, str]
) -> list[dict[str, Any]]:
    """Downloads one or more videos into the download folder and returns per-URL results."""

    async def _download_one(raw_url: str) -> dict[str, Any]:
        per_query = dict(params)
        per_query["url"] = raw_url
        try:
            url, filepath, info = await _download_video_with_info(per_query)
            return {
                "url": url,
                "status": "downloaded",
                "file": filepath,
                "title": info.get("title"),
                "id": info.get("id"),
            }
        except Error403Whitelist:
            if len(urls) == 1:
                raise
            return {
                "url": raw_url,
                "status": "error",
                "error": "Domain not in whitelist",
            }
        except Exception as exc:
            return {
                "url": raw_url,
                "status": "error",
                "error": str(exc) or type(exc).__name__,
            }

    return list(await asyncio.gather(*(_download_one(u) for u in urls)))


# ---------------------------------------------------------------------------
# Channel "Videos" tab: download only today's uploads
# ---------------------------------------------------------------------------

def _local_midnight_timestamp() -> int:
    """Unix timestamp for 00:00 today in the server's local time zone.

    Using the exact upload timestamp (instead of the UTC-based upload_date)
    avoids missing videos uploaded after midnight local time but before midnight UTC.
    """
    now = datetime.now().astimezone()
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return int(midnight.timestamp())

def _today_folder(url: str) -> str:
    """download/<channel>_<tab>_<YYYY-MM-DD>/ e.g. download/DDnews_videos_2026-11-27"""
    parts = [x for x in urlparse(url).path.split("/") if x]
    name = "_".join(p.lstrip("@") for p in parts) or "channel"
    name = re.sub(r"[^\w.-]+", "_", name)
    folder = os.path.join(
        get_download_dir(), f"{name}_{datetime.now().strftime('%Y-%m-%d')}"
    )
    os.makedirs(folder, exist_ok=True)
    return folder


def _sanitize_folder_part(name: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]+', "_", name).strip().strip(".")
    return cleaned or "channel"


def _extract_channel_name_from_url(url: str) -> Optional[str]:
    """Extract readable channel handle/name from URLs like /@DDnews/videos."""
    parts = [unquote(p) for p in urlparse(url).path.split("/") if p]
    if not parts:
        return None
    if parts[0].startswith("@") and len(parts[0]) > 1:
        return _sanitize_folder_part(parts[0][1:])
    if parts[0] in ("c", "user") and len(parts) > 1:
        return _sanitize_folder_part(parts[1])
    return None


def _get_today_download_target(url: str) -> tuple[str, str]:
    """Return (target_dir, outtmpl) inside download/<channel>_<YYYY-MM-DD>."""
    base_dir = get_download_dir()
    today_str = datetime.now().astimezone().strftime("%Y-%m-%d")
    channel_name = _extract_channel_name_from_url(url)
    if channel_name:
        target_dir = os.path.join(base_dir, f"{channel_name}_{today_str}")
        os.makedirs(target_dir, exist_ok=True)
        return target_dir, os.path.join(target_dir, "%(title)s [%(id)s].%(ext)s")

    # Fallback when URL uses /channel/UC... without a handle: let yt-dlp name the folder.
    folder_tmpl = f"%(channel,uploader,playlist_channel,playlist_uploader|channel)s_{today_str}"
    return base_dir, os.path.join(base_dir, folder_tmpl, "%(title)s [%(id)s].%(ext)s")


_DOWNLOADED_ID_RE = re.compile(r"\[([A-Za-z0-9_\-]{6,15})\]\.[^.]+$")


def _already_downloaded_ids(target_dir: str) -> set[str]:
    """Scan the target folder and return video IDs already present as files.
    Filenames follow the pattern: %(title)s [%(id)s].%(ext)s
    """
    ids: set[str] = set()
    if not os.path.isdir(target_dir):
        return ids
    for name in os.listdir(target_dir):
        m = _DOWNLOADED_ID_RE.search(name)
        if m:
            ids.add(m.group(1))
    return ids


def _build_today_options(
    url: str,
    finished_files: list[str],
    outcomes: Optional[list[dict[str, Any]]] = None,
    on_outcome=None,
    on_candidate=None,
) -> tuple[str, dict[str, Any]]:
    outcomes = outcomes if outcomes is not None else []

    def _record_outcome(outcome: dict[str, Any]) -> None:
        outcomes.append(outcome)
        last_status[outcome["video_id"]] = outcome["status"]
        if on_outcome is not None:
            on_outcome(dict(outcome))

    last_status: dict[str, str] = {}
    completed_video_id: Optional[str] = None
    last_video_channel: Optional[str] = None
    active_video_id: Optional[str] = None
    target_dir, outtmpl = _get_today_download_target(url)
    since = _local_midnight_timestamp()

    # Collect IDs already on disk so we can skip them without any extra file.
    existing_ids = _already_downloaded_ids(target_dir)
    base_filter = match_filter_func(f"timestamp >=? {since}")

    def _skip_existing(info: dict[str, Any], incomplete: bool = False) -> Optional[str]:
        nonlocal active_video_id
        active_video_id = None
        # First apply the timestamp filter (may raise RejectedVideoReached for old videos)
        result = base_filter(info, incomplete=incomplete)
        if result is not None:
            if info.get("id"):
                _record_outcome({
                    "video_id": str(info["id"]), "title": info.get("title"),
                    "channel": info.get("channel") or info.get("uploader"),
                    "status": "skipped_old", "reason": str(result),
                })
            return result  # rejected by timestamp
        vid_id = info.get("id", "")
        if vid_id and vid_id in existing_ids:
            log.info(f"Skipping already-downloaded video: {vid_id}")
            _record_outcome({
                "video_id": str(vid_id), "title": info.get("title"),
                "channel": info.get("channel") or info.get("uploader"),
                "status": "already_downloaded", "reason": "File already exists on disk",
            })
            return f"Already downloaded (id={vid_id}), skipping"
        if vid_id:
            if on_candidate is not None and not on_candidate(str(vid_id)):
                _record_outcome({
                    "video_id": str(vid_id), "title": info.get("title"),
                    "channel": info.get("channel") or info.get("uploader"),
                    "status": "skipped_unavailable",
                    "reason": "Video is being processed by another scheduler run",
                })
                return f"Already being processed (id={vid_id}), skipping"
            active_video_id = str(vid_id)
            _record_outcome({
                "video_id": str(vid_id), "title": info.get("title"),
                "channel": info.get("channel") or info.get("uploader"),
                "status": "in_progress",
            })
        return None

    def _track_progress(data: dict[str, Any]) -> None:
        nonlocal completed_video_id, last_video_channel
        info = data.get("info_dict") or {}
        video_id = info.get("id")
        if not video_id:
            return
        status = data.get("status")
        if status not in ("downloading", "finished", "error"):
            return
        outcome = {
            "video_id": str(video_id),
            "title": info.get("title"),
            "channel": info.get("channel") or info.get("uploader"),
            "status": {"downloading": "in_progress", "finished": "downloaded", "error": "failed"}[status],
            "download_path": data.get("filename"),
        }
        last_video_channel = info.get("channel") or info.get("uploader") or last_video_channel
        if status == "error":
            outcome["reason"] = str(data.get("error") or "Download failed")
        elif status == "finished":
            completed_video_id = str(video_id)
        if last_status.get(str(video_id)) == outcome["status"] and outcome["status"] != "failed":
            return  # progress hooks can fire repeatedly while bytes are downloading
        _record_outcome(outcome)

    class _DownloadLogger:
        def debug(self, message: str) -> None:
            log.debug("yt-dlp: %s", message)

        def warning(self, message: str) -> None:
            log.warning("yt-dlp: %s", message)

        def error(self, message: str) -> None:
            log.error("yt-dlp: %s", message)
            if active_video_id:
                _record_outcome({
                    "video_id": active_video_id,
                    "status": "failed",
                    "reason": str(message),
                })

    def _track_final_file(filepath: str) -> None:
        nonlocal active_video_id
        finished_files.append(filepath)
        if completed_video_id:
            _record_outcome({
                "video_id": completed_video_id,
                "channel": last_video_channel,
                "status": "downloaded",
                "download_path": filepath,
            })
            active_video_id = None

    opts = {
        "quiet": True,
        "logger": _DownloadLogger(),
        "noplaylist": False,  # we WANT the channel's videos
        # `>=?` lets incomplete/flat entries pass until full timestamp is fetched
        "match_filter": _skip_existing,
        "break_on_reject": True,  # Latest tab is newest-first: stop at first old video
        "lazy_playlist": True,   # don't load the whole channel first
        "ignoreerrors": True,    # skip private/broken videos
        "format_sort": list(sort_opts[0]),
        # Truncate by UTF-8 byte length to stay below common 255-byte filename limits.
        "outtmpl": outtmpl.replace("%(title)s", "%(title).150B"),
        # called once per video with the final file path (after merging)
        "post_hooks": [_track_final_file],
        "progress_hooks": [_track_progress],
    }
    return target_dir, opts


def _extract_today_sync(url: str, on_outcome=None, on_candidate=None) -> tuple[str, list[str], list[dict[str, Any]]]:
    finished_files: list[str] = []
    outcomes: list[dict[str, Any]] = []
    target_dir, opts = _build_today_options(url, finished_files, outcomes, on_outcome, on_candidate)
    with YoutubeDL(opts) as ytdl:
        try:
            ytdl.extract_info(url, download=True)
        except RejectedVideoReached:
            # With break_on_reject enabled, the first video older than today
            # ends the channel scan. That's expected, not a failed download.
            pass
        except DownloadError as exc:
            # Preserve per-video IDs already observed by progress hooks and
            # make their interrupted attempts visible to the scheduler.
            reason = str(exc)
            current_by_id = {outcome["video_id"]: outcome for outcome in outcomes}
            for outcome in current_by_id.values():
                if outcome["status"] == "in_progress":
                    outcome.update({"status": "failed", "reason": reason})
                    if on_outcome is not None:
                        on_outcome(dict(outcome))
            log.error("Today's video extraction failed for %s: %s", url, reason)
    if finished_files:
        target_dir = os.path.dirname(finished_files[0])
    return target_dir, finished_files, outcomes


async def downloadTodayVideos(query: Mapping[str, str], on_outcome=None, on_candidate=None) -> dict[str, Any]:
    """Download all of today's uploads (after local midnight) into download/<channel>_<date>."""
    rid = random.getrandbits(16)
    raw_url = query.get("url") or query.get("u")
    if not raw_url:
        raise Error400BadRequest

    # Don't use normalizeUrl here: it may rewrite channel URLs into watch?v= form.
    url = raw_url if re.match(r"^https?://", raw_url) else f"https://{raw_url}"
    if domain_whitelist and not domain_whitelist.allows(url):
        raise Error403Whitelist

    log.info(f"[{rid}] Downloading today's videos from {url}")
    await _wait_for_pool_slot(rid)
    pool.add()
    try:
        target_dir, files, outcomes = await asyncio.to_thread(
            _extract_today_sync, url, on_outcome, on_candidate
        )
    finally:
        pool.remove()

    log.info(f"[{rid}] Downloaded {len(files)} video(s) from today into {target_dir}")
    return {"url": url, "download_dir": target_dir, "count": len(files), "files": files, "outcomes": outcomes}


def _discover_today_sync(channel_url: str) -> list[dict[str, Any]]:
    """Extract metadata for today's channel uploads without downloading them."""
    since = _local_midnight_timestamp()
    timestamp_filter = match_filter_func(f"timestamp >=? {since}")
    candidates: dict[str, dict[str, Any]] = {}

    def _today_filter(info: dict[str, Any], incomplete: bool = False) -> Optional[str]:
        rejection = timestamp_filter(info, incomplete=incomplete)
        if rejection is not None:
            return rejection
        video_id = info.get("id")
        if video_id:
            candidates[str(video_id)] = {
                "video_id": str(video_id),
                "source_url": f"https://www.youtube.com/watch?v={str(video_id)}",
                "title": info.get("title"),
                "channel": info.get("channel") or info.get("uploader"),
                "status": "pending",
                "reason": None,
                "download_path": None,
                "file_size": None,
            }
        return None

    options = {
        "quiet": True,
        "skip_download": True,
        "noplaylist": False,
        "match_filter": _today_filter,
        "break_on_reject": True,
        "lazy_playlist": True,
        "ignoreerrors": True,
    }
    with YoutubeDL(options) as ytdl:
        try:
            ytdl.extract_info(channel_url, download=False)
        except RejectedVideoReached:
            # Channel videos are newest-first; the first old upload ends discovery.
            pass
    return list(candidates.values())


async def discoverTodayVideos(channel_url: str) -> list[dict[str, Any]]:
    """Return metadata for today's uploads using the scheduler's local-midnight rule."""
    url = channel_url if re.match(r"^https?://", channel_url) else f"https://{channel_url}"
    if domain_whitelist and not domain_whitelist.allows(url):
        raise Error403Whitelist
    return await asyncio.to_thread(_discover_today_sync, url)


async def downloadTodayVideo(query: Mapping[str, str], channel_url: str) -> dict[str, Any]:
    """Download one video into the same channel/date folder as downloadTodayVideos."""
    rid = random.getrandbits(16)
    raw_url = query.get("url") or query.get("u")
    url, ytdl_opts, _, _ = _build_ytdl_options(raw_url, query, download=True)
    _, outtmpl = _get_today_download_target(channel_url)
    ytdl_opts["outtmpl"] = outtmpl.replace("%(title)s", "%(title).150B")
    log.info(f"[{rid}] Downloading today's channel video {url} into {os.path.dirname(outtmpl)}")
    info, filepath = await _run_ytdl(rid, url, ytdl_opts, download=True)
    return {
        "url": url,
        "file": filepath,
        "title": info.get("title"),
        "id": info.get("id"),
    }
