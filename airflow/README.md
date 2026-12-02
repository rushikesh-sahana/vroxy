# Airflow workflow

The `vroxy_youtube_video_downloader` DAG runs every ten minutes or on a manual
trigger. It checks each configured YouTube channel for uploads from local
midnight onward, matching Vroxy's existing today-only downloader behavior.

## Task flow

1. Validate the configured channel URLs and initialize Vroxy's video database.
2. Run one discovery task per channel. Discovery stores metadata as `pending`
   and returns only video IDs and their channel URL to Airflow.
3. Select IDs still marked `pending` or `failed` in MySQL.
4. Expand the selected IDs into one `download_today_video` task per video.
   Each task saves `in_progress`, then `downloaded` with its file path and size,
   or `failed` with the error. Already downloaded videos are not queued again.

For example, discovery of 300 eligible uploads creates 300 independent video
tasks. If 297 succeed and 3 fail, successful rows remain `downloaded`; Airflow
retries only the three failed task instances. Failed channel discovery tasks do
not prevent successful channels from proceeding to video downloads.

## Concurrency and retry setup

Channel discovery is limited by `VROXY_SCHEDULER_CHANNEL_CONCURRENCY` (default
`2`). Video tasks are limited by `VROXY_SCHEDULER_VIDEO_CONCURRENCY` (default
`4`) and the Airflow pool below. Create the pool once, with the desired worker
limit (the value `4` matches the default):

```bash
airflow pools set vroxy_video_downloads 4 "Vroxy video download concurrency"
```

Each Airflow task retries up to two times with exponential backoff. A retry
keeps the same video ID; it does not restart other successful video tasks.
Airflow's default maximum mapped-task count is 1024, enough for the expected
300-video run. Raise `core.max_map_length` if a run may exceed that.

## Worker configuration

Airflow workers need this project on `PYTHONPATH` and its dependencies
installed, including `yt-dlp[default]` and `PyMySQL`. YouTube downloads also
need a supported JavaScript runtime; install Deno 2.3 or newer and make sure the
Airflow scheduler and task runner inherit its `PATH`. Then install the project
dependencies in the Airflow environment:

```bash
source .venv-airflow/bin/activate
python -m pip install -r requirements.txt
deno --version
```

Set these in the environment used
by both the Airflow scheduler and task runner, or configure MySQL in
`settings.ini`:

- `VROXY_SCHEDULER_CHANNELS`: newline-separated YouTube `/videos` URLs.
- `VROXY_MYSQL_HOST`, `VROXY_MYSQL_PORT`, `VROXY_MYSQL_DATABASE`,
  `VROXY_MYSQL_USER`, `VROXY_MYSQL_PASSWORD`: Vroxy application database.
- `VROXY_DOWNLOAD_DIR`: download folder visible to the Airflow task runner.
- `VROXY_SCHEDULER_CHANNEL_CONCURRENCY`: parallel channel discovery limit.
- `VROXY_SCHEDULER_VIDEO_CONCURRENCY`: parallel download task limit.

Disable Vroxy's built-in interval scheduler (`[scheduler] enabled=false`) when
Airflow owns scheduling. Keep `[mysql] enabled=true` in the Vroxy web service
if `/videos` should display Airflow's statuses. Airflow's own metadata database
is separate from Vroxy's video database.
