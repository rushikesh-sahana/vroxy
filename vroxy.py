from __future__ import unicode_literals
import asyncio
import os
import logging as log
from aiohttp import web

from app.config import config
from app.middleware import makeTokenAuthzMiddleware
from app.resolver import downloadVideos, get_download_dir, resolveUrl, downloadTodayVideos
from app.scheduler import IntervalScheduler
from app.jobs.download_today_job import make_download_today_job_from_config
from app.database import Database
from app.video_repository import VideoRepository
from app.exceptions import (
    Error400BadRequest,
    Error403Forbidden,
    Error403Whitelist,
    Error404NotFound,
    Error408Timeout,
    Error410Gone,
    Error429TooManyRequests,
)

routes = web.RouteTableDef()
log.basicConfig(level=log.DEBUG)

ERROR_RESPONSES = {
    Error400BadRequest: (400, None),
    Error403Forbidden: (403, None),
    Error403Whitelist: (403, "Domain not in whitelist"),
    Error404NotFound: (404, None),
    Error408Timeout: (408, None),
    Error410Gone: (410, None),
    Error429TooManyRequests: (429, None),
}


def _error_response(exc: Exception) -> web.Response:
    status, text = ERROR_RESPONSES.get(type(exc), (500, None))
    if text is not None:
        return web.Response(status=status, text=text)
    return web.Response(status=status)


@routes.view("/healthz")
class Health(web.View):
    async def get(self):
        return web.Response(status=200, text="OK")


@routes.view("/download")
class VideoDownload(web.View):
    async def get(self):
        urls = self.request.query.getall("url", []) + self.request.query.getall(
            "u", []
        )
        if not urls:
            return web.Response(status=400, text="Missing Url Param")
        return await self._handle_download(urls, self.request.query)

    async def post(self):
        try:
            body = await self.request.json()
        except Exception:
            return web.Response(status=400, text="Invalid JSON body")

        if not isinstance(body, dict):
            return web.Response(status=400, text="JSON body must be an object")

        urls = body.get("urls") or ([] if not body.get("url") else [body["url"]])
        if not isinstance(urls, list) or not urls:
            return web.Response(status=400, text="Missing 'urls' list in JSON body")

        params = dict(self.request.query)
        for key in ("m", "f", "s"):
            if key in body and body[key] is not None:
                params[key] = str(body[key])
        return await self._handle_download([str(u) for u in urls], params)

    async def _handle_download(self, urls, params):
        try:
            results = await downloadVideos(urls, params)
        except Exception as exc:
            return _error_response(exc)

        all_failed = all(item["status"] != "downloaded" for item in results)
        status = 400 if all_failed else 200
        return web.json_response(
            {"download_dir": get_download_dir(), "downloads": results},
            status=status,
        )

@routes.view("/download_today")
class TodayDownload(web.View):
    """Download only today's uploads from a channel's /videos page.

    Example:
      /download_today?url=https://www.youtube.com/@DDnews/videos
    """

    async def get(self):
        if not self.request.query.get("url") and not self.request.query.get("u"):
            return web.Response(status=400, text="Missing Url Param")
        try:
            result = await downloadTodayVideos(self.request.query)
        except Exception as exc:
            log.exception("download_today failed")
            return _error_response(exc)
        return web.json_response(
            {"download_dir": get_download_dir(), **result}
        )


@routes.view("/scheduler/run-now")
class SchedulerRunNow(web.View):
    """Manually trigger the scheduled job right now (without waiting for next interval).

    POST /scheduler/run-now
    Returns 200 if the scheduler is running, 503 if it is disabled.
    """

    async def post(self):
        if _scheduler is None:
            return web.Response(
                status=503,
                text="Scheduler is not running. Enable it in settings.ini.",
            )
        # Fire-and-forget: don't wait for all downloads to finish
        asyncio.ensure_future(_scheduler.run_now())
        return web.json_response({"status": "triggered"})


@routes.view("/videos")
class VideoRecords(web.View):
    async def get(self):
        if _video_repository is None:
            return web.Response(status=503, text="Video database is not connected")
        try:
            limit = min(500, max(1, int(self.request.query.get("limit", "100"))))
        except ValueError:
            return web.Response(status=400, text="limit must be an integer")
        return web.json_response({"videos": await _video_repository.list_videos(limit)})




@routes.view("/")
class YTDLProxy(web.View):
    async def head(self):
        # log.debug('HEAD headers')
        # log.debug(self.request.headers)
        if not self.request.query.get("url") and not self.request.query.get("u"):
            res = web.Response(status=404)
            return res
        return await self.process()

    async def get(self):
        # log.debug('GET headers')
        # log.debug(self.request.headers)
        if not self.request.query.get("url") and not self.request.query.get("u"):
            res = web.Response(status=404, text="Missing Url Param")
            return res
        return await self.process()

    async def process(self):
        try:
            url = await resolveUrl(self.request.query)
            return web.Response(status=307, headers={"Location": url})
        except Exception as exc:
            return _error_response(exc)


async def strip_headers(req: web.Request, res: web.StreamResponse):
    del res.headers['Server']

app = web.Application()
if auth_tokens_config := config["server"].get("auth_tokens"):
    auth_tokens = [t.strip() for t in auth_tokens_config.split(",")]
    authz_middleware = makeTokenAuthzMiddleware(auth_tokens)
    app.middlewares.append(authz_middleware)

app.add_routes(routes)
app.on_response_prepare.append(strip_headers)

# ------------------------------------------------------------------
# Scheduler startup / shutdown
# ------------------------------------------------------------------

_scheduler: IntervalScheduler | None = None
_video_repository: VideoRepository | None = None
_database: Database | None = None


async def _on_startup(application: web.Application) -> None:
    global _scheduler, _video_repository, _database
    enabled = config.getboolean("scheduler", "enabled", fallback=False)
    mysql_enabled = config.getboolean("mysql", "enabled", fallback=False)
    job = make_download_today_job_from_config(config) if enabled else None
    if enabled and job is None:
        log.warning("Scheduler enabled but no channels configured — skipping")
    if not enabled:
        log.info("Scheduler disabled (Airflow or another external scheduler may own scheduling)")
    if not mysql_enabled and (not enabled or job is None):
        return

    _database = Database()
    await _database.connect()
    _video_repository = VideoRepository(_database)
    if not enabled or job is None:
        return

    job = make_download_today_job_from_config(config, _video_repository)

    interval_hours = config.getfloat("scheduler", "interval_hours", fallback=1.0)
    interval_seconds = max(60, int(interval_hours * 3600))
    _scheduler = IntervalScheduler(job_fn=job, interval_seconds=interval_seconds)
    await _scheduler.start()


async def _on_shutdown(application: web.Application) -> None:
    if _scheduler:
        await _scheduler.stop()
    if _database:
        await _database.close()


app.on_startup.append(_on_startup)
app.on_shutdown.append(_on_shutdown)

print("Starting Vroxy server.")
if os.environ.get("TMUX"):
    print("--- TMUX USAGE REMINDER ---")
    print("If the service is running in a TMUX instance, you can exit without killing the service with CTRL+B and then press D")
    print("If you run the CTRL+C command, you will kill the service making your urls return 502.")
    print(f"Remember you can restart the service by exiting the TMUX instance with CTRL+B and then D, then run 'bash {os.path.dirname(__file__)}/vroxy_reload.sh'", flush=True)
web.run_app(app, host=config["server"]["host"], port=config["server"]["port"])
