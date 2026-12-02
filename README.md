# Vroxy
Self-hosted light-weight server proxy for YoutubeDL, originally designed for use in VRChat.

Currently in alpha.

## Usage
Access the url via `https://mydomain/?url=https://youtube.com/watch?v=VIDEO_ID` to receive a 307 redirect to the direct link video url.

### Download videos to folder
Use the `/download` endpoint to download one or more videos (for example, 5 videos) into the configured download folder (default: `download_youtube`):

- `GET /download?url=<URL1>&url=<URL2>...`
- `POST /download` with JSON body `{"urls": ["<URL1>", "<URL2>", ...]}`

Or run directly from the CLI:
```bash
python3 download.py "<URL1>" "<URL2>" "<URL3>" "<URL4>" "<URL5>"
```

### Scheduled download history (MySQL)

When the scheduler is enabled, Vroxy uses SQLAlchemy to create a `videos` table in the configured MySQL database and stores video IDs, titles, source URLs, download paths, enum status, skip reasons, and an `is_active` flag (true by default). `created_at` and `last_attempt_at` are stored in UTC; the `/videos` endpoint marks returned UTC timestamps with `Z`. Configure `VROXY_MYSQL_HOST`, `VROXY_MYSQL_PORT`, `VROXY_MYSQL_DATABASE`, `VROXY_MYSQL_USER`, and `VROXY_MYSQL_PASSWORD`. The database must already exist and the configured user needs permission to create tables and insert/update rows and apply additive schema changes.

The scheduler creates a `download_leases` table and uses expiring MySQL claims for channels and video IDs. This prevents overlapping scheduler runs, including runs on separate server processes, from scanning the same channel or downloading the same video at once. Active workers renew their leases; after a process crash, another run can reclaim work when the lease expires. A channel already claimed by another worker is skipped for that scheduler tick. Channels run concurrently up to `channel_concurrency`; yt-dlp scans videos sequentially within each channel. Failed videos are retried during the run with exponential backoff. Configure `VROXY_SCHEDULER_CHANNEL_CONCURRENCY` (default `2`), `VROXY_SCHEDULER_LEASE_SECONDS` (default `300`), `VROXY_SCHEDULER_MAX_RETRIES` (default `2`), and `VROXY_SCHEDULER_RETRY_BACKOFF_SECONDS` (default `15`) or set the corresponding keys in `[scheduler]` in `settings.ini`.

Database code is separated by responsibility: `app/database.py` owns the engine lifecycle and schema initialization, `app/models.py` defines the table and status enum, and `app/video_repository.py` handles record queries. The scheduler job depends on a small repository interface so downloader or persistence implementations can be substituted independently.

Install dependencies with `python -m pip install -r requirements.txt`. The aiohttp requirement is kept current so pip can select compatible `frozenlist`, `multidict`, and `yarl` releases for newer Python versions.

Read the latest records from `GET /videos?limit=100`. Status values are `pending`, `in_progress`, `downloaded`, `failed`, `already_downloaded`, `skipped_old`, and `skipped_unavailable`.

### Apache Airflow

An optional Airflow DAG is available at [airflow/dags/vroxy_video_download_dag.py](airflow/dags/vroxy_video_download_dag.py). It discovers today's uploads per channel, then creates one mapped Airflow task per eligible video. A pool controls concurrent downloads, and Airflow retries failed videos individually. Statuses continue to be written to Vroxy's MySQL database. See [airflow/README.md](airflow/README.md) for worker configuration and pool setup. Disable Vroxy's built-in scheduler when Airflow owns the schedule.

### Optional parameters
- `f`: Specific format id for the given url that is desired. This is something that is looked up ahead of time via manually checking --list-formats in ytdl.
- `s`: Custom sort order for ytdl to determine what it thinks is 'best'. Sort order options can be found [Here](https://github.com/yt-dlp/yt-dlp/blob/release/README.md#sorting-formats)
- `m`: Specific presets for sort order options
    - `0` - aka "hasvid,hasaud,res:1440" for decent sized media with audio+video, generally compatible with all platforms
    - `1` - aka "hasvid,hasaud,res" for sort preferring audio+video with the highest quality
    - `2` - aka "hasvid,hasaud,+res" for sort preferring audio+video with the lowest quality
    - `3` - aka "hasvid,res,codec:vp9" for sort preferring highest quality with priority on VP9 codec for platform compatibility
    - `4` - aka "hasvid,res" for sort preferring highest quality without concern for codec or audio

If you specified authorization tokens in your configuration, use one of the following to authorize yourself:
- Send an authorization header: `Authorization: Bearer <your token>`.
- Use the `?token=<your token>` query parameter.

## Configuration

Use the following environment variables to configure the server.

Name | Purpose | Default
--|--|--
`VROXY_HOST` | The host the server should bind to. | `0.0.0.0`
`PORT` | Port the server should bind to. | `8008`
`VROXY_WHITELIST` | Path to a whitelist file | No whitelist
`VROXY_AUTH_TOKENS` | comma separated list of bearer tokens. Enables authorization. | Unauthorized access allowed
`VROXY_DOWNLOAD_DIR` | Folder where `/download` and `download.py` save videos | `download_youtube`
`VROXY_SCHEDULER_CHANNEL_CONCURRENCY` | Maximum number of scheduled channel scans running concurrently per server process | `2`
`VROXY_SCHEDULER_LEASE_SECONDS` | Expiry interval for scheduler channel/video claims; active work renews claims | `300`
`VROXY_SCHEDULER_MAX_RETRIES` | Maximum in-run retries for videos reported failed by yt-dlp | `2`
`VROXY_SCHEDULER_RETRY_BACKOFF_SECONDS` | Initial delay before in-run retries; delay doubles each attempt | `15`
`VROXY_MYSQL_ENABLED` | Connect Vroxy to its video database even when its built-in scheduler is disabled | `false`

### Whitelist file

You may provide a whitelist file path via `VROXY_WHITELIST`. This is a text file where each line is a domain pattern to whitelist.
You may specify:
- Fully qualified domains: `[subdomain.]domain.tld`
- Wildcard subdomains: `*.domain.tld`
- Use `#` to add comments.

We include [an example config](/config/vrchat-whitelist.txt) which attempts to match the [VRChat Video Player Whitelist](https://docs.vrchat.com/docs/www-whitelist).

## Deployment

### Prerequisites:
- Ensure you have a VPS or better with a linux OS on it (debian is recommended). You will need to be able to run commands with escalated privilege.
- Ensure you have a domain name setup correctly with the desired DNS A entry pointing to your server's public IP address.

### Debian/Ubuntu Setup:

Pull the repo's install script and run it:  
```bash
curl -o vroxy_install.sh https://raw.githubusercontent.com/techanon/vroxy/master/vroxy_install_deb.sh\
  && sudo bash ./vroxy_install.sh
```

- This will pull in all dependencies and setup the nginx reverse proxy and SSL certs for you.
- The script will use `/var/vroxy` as the install folder by default, but you can specify another location if you wish.
- If running on an OS without the sudo command, you will either need to login as root `su -` or install sudo and add yourself as a sudo user.

#### After install
- Run the reload script to update and (re)start the service: `bash /var/vroxy/vroxy_reload.sh`
- You can examine the service log with: `tmux a -t vroxy`
- Exit tmux with `CTRL+B` followed by the `D` key.

### Generic Setup:
- Setup a public facing server on your VPS or whatever.
    - This requires something like Apache or Nginx and some SSL cert assigned (using LetsEncrypt's certbot tool is the recommended option)
    - Quest _requires_ HTTPS, so the SSL cert is a must.
- Install python3 (make sure the `pip` tool is also installed)
- Clone this repo to the server at your desired file path. `/var/vroxy` is recommended.
- Navigate your terminal to the given folder that Vroxy was cloned into.
- Install the dependant packages for python via `python3 -m pip install -U yt-dlp aiohttp`
- Copy example.ini to settings.ini and change the settings as you need
- Run the server via `python3 /path/to/repo/vroxy.py`
    - You may want to consider a terminal multiplexer (like tmux) to run the service without needing to be connected to the terminal.

### Docker deployment

In general you can deploy `ghcr.io/techanon/vroxy:dev` to any platform that supports running docker containers.

#### VPS

On a bare VPS with [Docker][docker-install] and [docker-compose][docker-compose-install] installed:
1. Clone the repo
2. Copy example.ini to setup.ini and fill in the proper values
3. ```sh
   docker-compose up -d
   ```

#### Google Cloud Platform: [Cloud Run](https://cloud.google.com/run)

1. Push your docker container to [Google Cloud Registry](https://cloud.google.com/container-registry) or use the official one: <tbd>
2. All the default settings should just work. But you might want to take care to look at the following settings:
  - Set maximum replicas to 1
  - Allow all traffic
  - Allow unauthenticated invocations
3. After a short initialization time, you should have a public service up and running

## Development

### Docker development

- Ensure you [have Docker installed][docker-install].
- [Install docker-compose][docker-compose-install]
- [Install make](https://command-not-found.com/make)

Using make is optional if you already know how to use docker-compose.

To build the docker containers:

```sh
make
```

Run the tests:

```sh
make test
```
```sh
make test-e2e
```

To launch a shell inside the dev container:

```sh
make sh
```

To run the local development server:

```
docker-compose up
```

[docker-install]: https://docs.docker.com/engine/install/
[docker-compose-install]: https://docs.docker.com/compose/install/
