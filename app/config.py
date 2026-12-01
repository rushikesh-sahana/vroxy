

from configparser import ConfigParser
from os import path
import os

config = ConfigParser()
config["server"] = {
    "host": os.getenv("VROXY_HOST", "0.0.0.0"),
    "port": os.getenv("PORT", "8420"),
    "whitelist": os.getenv("VROXY_WHITELIST", ""),
    "auth_tokens": os.getenv("VROXY_AUTH_TOKENS", ""),
    "download_dir": os.getenv("VROXY_DOWNLOAD_DIR", "download"),
}
config["ytdl"] = {
    "pool_size": os.getenv("VROXY_POOL_SIZE", "10"),
}
config["scheduler"] = {
    # Set to "false" to disable the background job entirely
    "enabled": os.getenv("VROXY_SCHEDULER_ENABLED", "false"),
    # How often to poll each channel (in hours). Fractions allowed, e.g. 0.5 = 30 min
    "interval_hours": os.getenv("VROXY_SCHEDULER_INTERVAL_HOURS", "1"),
    # Newline-separated channel URLs to poll; leave empty to disable
    "channels": os.getenv("VROXY_SCHEDULER_CHANNELS", ""),
    # Maximum channel scans running at once across this process.
    "channel_concurrency": os.getenv("VROXY_SCHEDULER_CHANNEL_CONCURRENCY", "2"),
    # Expiring cross-process ownership interval; active jobs renew it periodically.
    "lease_seconds": os.getenv("VROXY_SCHEDULER_LEASE_SECONDS", "300"),
    "max_retries": os.getenv("VROXY_SCHEDULER_MAX_RETRIES", "2"),
    "retry_backoff_seconds": os.getenv("VROXY_SCHEDULER_RETRY_BACKOFF_SECONDS", "15"),
}
config["mysql"] = {
    "host": os.getenv("VROXY_MYSQL_HOST", "127.0.0.1"),
    "port": os.getenv("VROXY_MYSQL_PORT", "3306"),
    "database": os.getenv("VROXY_MYSQL_DATABASE", "vroxy"),
    "user": os.getenv("VROXY_MYSQL_USER", "root"),
    "password": os.getenv("VROXY_MYSQL_PASSWORD", "root"),
}
settings_file = path.join(os.getcwd(), "settings.ini")
if path.isfile(settings_file):
    config.read(settings_file)
del settings_file
