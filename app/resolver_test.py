from datetime import datetime
import asyncio
import os
from unittest.mock import MagicMock

import pytest

from app import resolver
from app.exceptions import Error400BadRequest, Error403Whitelist


@pytest.fixture(autouse=True)
def reset_resolver_state(tmp_path, monkeypatch):
    download_dir = tmp_path / "download"
    monkeypatch.setitem(resolver.config["server"], "download_dir", str(download_dir))
    monkeypatch.setattr(resolver, "domain_whitelist", None)
    resolver.cache_map.clear()
    resolver.pool.count = 0
    yield download_dir


def test_get_download_dir_creates_directory(reset_resolver_state):
    download_dir = reset_resolver_state
    assert not download_dir.exists()
    result = resolver.get_download_dir()
    assert result == str(download_dir)
    assert download_dir.is_dir()


def test_resolve_url_downloads_into_download_folder(monkeypatch, reset_resolver_state):
    download_dir = reset_resolver_state
    captured = {}

    class FakeYoutubeDL:
        def __init__(self, opts):
            captured["opts"] = opts

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def extract_info(self, url, download=False):
            captured["url"] = url
            captured["download"] = download
            return {
                "id": "abc123",
                "title": "Sample Video",
                "formats": [
                    {
                        "url": "https://cdn.example.com/video.mp4?expire=9999999999",
                        "format_id": "18",
                        "format": "18 - 640x360 (360p)",
                    }
                ],
                "requested_downloads": [
                    {"filepath": str(download_dir / "Sample Video [abc123].mp4")}
                ],
            }

    monkeypatch.setattr(resolver, "YoutubeDL", FakeYoutubeDL)

    resolved = asyncio.run(
        resolver.resolveUrl({"url": "https://www.youtube.com/watch?v=abc123&list=PL1"})
    )

    assert resolved == "https://cdn.example.com/video.mp4?expire=9999999999"
    assert captured["download"] is True
    assert captured["url"] == "https://www.youtube.com/watch?v=abc123"
    assert captured["opts"]["outtmpl"].startswith(str(download_dir) + os.sep)
    assert captured["opts"]["noplaylist"] is True
    assert resolver.pool.count == 0


def test_resolve_url_cleans_cache_on_error(monkeypatch):
    class FailingYoutubeDL:
        def __init__(self, opts):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def extract_info(self, url, download=False):
            raise resolver.DownloadError("boom")

    monkeypatch.setattr(resolver, "YoutubeDL", FailingYoutubeDL)

    with pytest.raises(Error400BadRequest):
        asyncio.run(resolver.resolveUrl({"url": "https://www.youtube.com/watch?v=bad"}))

    assert resolver.cache_map == {}
    assert resolver.pool.count == 0


def test_download_video_saves_to_download_folder(monkeypatch, reset_resolver_state):
    download_dir = reset_resolver_state
    expected_path = str(download_dir / "Test Title [xyz].mp4")

    class FakeYoutubeDL:
        def __init__(self, opts):
            self.opts = opts

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def extract_info(self, url, download=False):
            assert download is True
            assert self.opts["outtmpl"].startswith(str(download_dir) + os.sep)
            return {"id": "xyz", "title": "Test Title", "ext": "mp4"}

        def prepare_filename(self, info):
            return expected_path

    monkeypatch.setattr(resolver, "YoutubeDL", FakeYoutubeDL)

    filepath = asyncio.run(
        resolver.downloadVideo({"url": "https://www.youtube.com/watch?v=xyz"})
    )
    assert filepath == expected_path
    assert resolver.pool.count == 0


def test_download_videos_batch_and_partial_failure(monkeypatch, reset_resolver_state):
    download_dir = reset_resolver_state

    class FakeYoutubeDL:
        def __init__(self, opts):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def extract_info(self, url, download=False):
            if "fail" in url:
                raise resolver.DownloadError("unavailable")
            return {
                "id": "ok1",
                "title": "OK Video",
                "requested_downloads": [
                    {"filepath": str(download_dir / "OK Video [ok1].mp4")}
                ],
            }

    monkeypatch.setattr(resolver, "YoutubeDL", FakeYoutubeDL)

    results = asyncio.run(
        resolver.downloadVideos(
            [
                "https://www.youtube.com/watch?v=ok1",
                "https://www.youtube.com/watch?v=fail",
            ],
            {},
        )
    )

    assert len(results) == 2
    assert results[0] == {
        "url": "https://www.youtube.com/watch?v=ok1",
        "status": "downloaded",
        "file": str(download_dir / "OK Video [ok1].mp4"),
        "title": "OK Video",
        "id": "ok1",
    }
    assert results[1]["status"] == "error"
    assert results[1]["url"] == "https://www.youtube.com/watch?v=fail"


def test_download_videos_single_whitelist_error(monkeypatch):
    whitelist = MagicMock()
    whitelist.allows.return_value = False
    monkeypatch.setattr(resolver, "domain_whitelist", whitelist)

    with pytest.raises(Error403Whitelist):
        asyncio.run(resolver.downloadVideos(["https://blocked.example/video"], {}))


def test_download_today_uses_channel_date_subfolder(monkeypatch, reset_resolver_state):
    download_dir = reset_resolver_state
    today_str = datetime.now().astimezone().strftime("%Y-%m-%d")
    expected_dir = download_dir / f"DDnews_{today_str}"
    captured = {}

    class FakeYoutubeDL:
        def __init__(self, opts):
            captured["opts"] = opts

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def extract_info(self, url, download=False):
            captured["url"] = url
            captured["download"] = download
            saved = str(expected_dir / "News [abc].mp4")
            for hook in captured["opts"]["post_hooks"]:
                hook(saved)
            raise resolver.RejectedVideoReached("older video reached")

    monkeypatch.setattr(resolver, "YoutubeDL", FakeYoutubeDL)

    result = asyncio.run(
        resolver.downloadTodayVideos(
            {"url": "https://www.youtube.com/@DDnews/videos"}
        )
    )

    assert "playlistend" not in captured["opts"]
    assert captured["opts"]["outtmpl"] == str(expected_dir / "%(title)s [%(id)s].%(ext)s")
    assert expected_dir.is_dir()
    assert result == {
        "url": "https://www.youtube.com/@DDnews/videos",
        "download_dir": str(expected_dir),
        "count": 1,
        "files": [str(expected_dir / "News [abc].mp4")],
    }
