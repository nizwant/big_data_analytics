"""Monthly GeoIP database refresh: DB-IP Lite (city and ASN) -> HDFS /data/ref/geoip.

The Spark job geo_daily_downloads (src/spark/jobs/geo_daily_downloads.py) looks up the client
IPs of the logs in these files. One task per edition downloads the month's file and stores it,
unpacked, at

    /data/ref/geoip/dbip-<edition>-lite/month=YYYY-MM/dbip-<edition>-lite.mmdb

the month being that of the run (UTC). A file that is already in HDFS is not downloaded again,
so reruns are cheap. Older months are kept, so a job can be pinned to one (GEOIP_MONTH). If the
month's file is not published yet, the task fails and retries every 6 hours; the jobs keep using
the previous month meanwhile. Only when HDFS has no snapshot at all does it fall back to the
previous month's file, so that a first deploy always ends up with one.

Data: IP Geolocation by DB-IP (https://db-ip.com), CC BY 4.0. The free "lite" databases need no
account and are updated monthly; they use the GeoIP2 record layout, read with maxminddb.

DBIP_URL_TEMPLATE (environment of the airflow service) replaces the download URL; {edition} and
{month} are filled in. It may also be a local path, e.g. for offline dev.

The DAG is unpaused at creation (it needs no secret), so after a deploy it runs at once for the
latest monthly slot. By hand:
    docker compose exec airflow airflow dags trigger geoip_refresh
"""

from __future__ import annotations

import gzip
import logging
import os
import shutil
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import dag, get_current_context, task
from webhdfs_io import hdfs_client, put_file

log = logging.getLogger(__name__)

ROOT = "/data/ref/geoip"
EDITIONS = ("city", "asn")
DEFAULT_URL_TEMPLATE = "https://download.db-ip.com/free/dbip-{edition}-lite-{month}.mmdb.gz"
# Every MaxMind DB file ends with its metadata, which starts with this marker (at most 128 KiB
# from the end), so a truncated download or an HTML error page fails the check.
MMDB_MARKER = b"\xab\xcd\xefMaxMind.com"


def snapshot_path(edition: str, month: str) -> str:
    return f"{ROOT}/dbip-{edition}-lite/month={month}/dbip-{edition}-lite.mmdb"


def stored_months(client, edition: str) -> list[str]:
    """Months of the edition with a complete file in HDFS (not just an interrupted .tmp)."""
    folder = f"{ROOT}/dbip-{edition}-lite"
    if not client.status(folder, strict=False):
        return []
    months = [name.removeprefix("month=") for name in client.list(folder) if name.startswith("month=")]
    return [m for m in months if client.status(snapshot_path(edition, m), strict=False)]


def is_mmdb(path: Path) -> bool:
    with path.open("rb") as f:
        f.seek(max(path.stat().st_size - 128 * 1024, 0))
        return MMDB_MARKER in f.read()


def fetch(source: str, dest: Path) -> bool:
    """Download (or copy) `source` to `dest`; False if it does not exist."""
    if not source.startswith(("http://", "https://")):
        if not Path(source).exists():
            return False
        shutil.copyfile(source, dest)
        return True

    import httpx

    with httpx.stream("GET", source, timeout=120, follow_redirects=True) as resp:
        if resp.status_code == 404:
            return False
        resp.raise_for_status()
        with dest.open("wb") as f:
            for chunk in resp.iter_bytes(1 << 20):
                f.write(chunk)
    return True


def land(client, edition: str, month: str) -> bool:
    """Store the edition's file of `month` in HDFS; False if it is not published."""
    template = os.environ.get("DBIP_URL_TEMPLATE", "").strip() or DEFAULT_URL_TEMPLATE
    source = template.format(edition=edition, month=month)
    path = snapshot_path(edition, month)
    with tempfile.TemporaryDirectory() as tmp:
        packed, mmdb = Path(tmp) / "download", Path(tmp) / "db.mmdb"
        if not fetch(source, packed):
            log.info("%s: not found", source)
            return False
        if source.endswith(".gz"):
            with gzip.open(packed, "rb") as src, mmdb.open("wb") as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
        else:
            packed.rename(mmdb)
        if not is_mmdb(mmdb):
            raise RuntimeError(f"{source} is not a MaxMind DB file")
        put_file(client, mmdb, path)
        log.info("%s: %d bytes from %s", path, mmdb.stat().st_size, source)
    return True


@dag(
    schedule="0 5 2 * *",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["geoip", "batch"],
    doc_md=__doc__,
)
def geoip_refresh():
    @task(retries=4, retry_delay=timedelta(hours=6), execution_timeout=timedelta(minutes=30))
    def land_dbip(edition: str) -> str:
        run_after = get_current_context()["dag_run"].run_after.astimezone(timezone.utc)
        month = run_after.strftime("%Y-%m")
        previous = (run_after.replace(day=1) - timedelta(days=1)).strftime("%Y-%m")
        client = hdfs_client()

        path = snapshot_path(edition, month)
        if client.status(path, strict=False):
            log.info("%s exists", path)
            return path
        if land(client, edition, month):
            return path

        older = stored_months(client, edition)
        if older:
            raise RuntimeError(
                f"DB-IP {edition} {month} is not published yet; the jobs keep using {max(older)}"
            )
        if land(client, edition, previous):
            return snapshot_path(edition, previous)
        raise RuntimeError(f"DB-IP {edition}: neither {month} nor {previous} found")

    for edition in EDITIONS:
        land_dbip.override(task_id=f"land_{edition}")(edition)


geoip_refresh()
