"""WebHDFS helpers shared by the DAGs (github_watchlist, geoip_refresh).

Through the connection webhdfs_default (AIRFLOW_CONN_WEBHDFS_DEFAULT in docker-compose.yml).
Writes go to path.tmp first and are then renamed over the target, so no reader sees a
half-written file.
"""

from __future__ import annotations

from pathlib import Path


def hdfs_client():
    from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook

    return WebHDFSHook().get_conn()


def _replace(client, tmp_path: str, path: str) -> None:
    client.delete(path)  # WebHDFS cannot rename over an existing file
    client.rename(tmp_path, path)


def put_bytes(client, data: bytes, path: str) -> None:
    """Write `data` to `path`."""
    client.makedirs(path.rsplit("/", 1)[0])
    client.write(path + ".tmp", data=data, overwrite=True)
    _replace(client, path + ".tmp", path)


def put_file(client, local: Path, path: str) -> None:
    """Upload the local file `local` to `path`, streamed rather than read into memory."""
    client.makedirs(path.rsplit("/", 1)[0])
    client.upload(path + ".tmp", str(local), overwrite=True)
    _replace(client, path + ".tmp", path)


def get_file(client, path: str, local: Path) -> bool:
    """Download `path` (or what an interrupted put left in path.tmp); False if neither exists."""
    for candidate in (path, path + ".tmp"):
        if client.status(candidate, strict=False):
            client.download(candidate, str(local), overwrite=True)
            return True
    return False
