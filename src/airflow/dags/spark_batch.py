"""Daily Spark batch jobs: compaction of Flink's small files, then the batch views of the dashboard.

    compact_hdfs -> package_daily_downloads -> geo_daily_downloads
        -> package_aggregates -> mirror_aggregates -> data_quality -> release_lag

The order matters: a job that reads the Flink zones during a compaction can count rows twice, so
the views are computed after it, and not at all if it fails. Each task asks the service
spark-runner (src/spark/jobs/job_runner.py) to run the job and waits for it; the driver's full log
is in HDFS /spark/driver-logs and in the history server.

A task fails, and is retried, while another Spark application runs on the cluster. A compaction
that was killed leaves /data/.compaction/lock, and fails until someone deletes it
(deploy/README.md, "Compacting the small files").

The DAG is created paused. Turn it on:
    docker compose exec airflow airflow dags unpause spark_batch
It then runs once for the latest 02:00 (UTC) slot, and daily after that.
"""

import json
import logging
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task

log = logging.getLogger(__name__)

RUNNER_URL = os.environ.get("SPARK_RUNNER_URL", "http://spark-runner:8077")
JOBS = (
    "compact_hdfs",
    "package_daily_downloads",
    "geo_daily_downloads",
    "package_aggregates",
    "mirror_aggregates",
    "data_quality",
    "release_lag",
)
POLL_S = 30


def call(method: str, path: str) -> dict:
    request = urllib.request.Request(RUNNER_URL + path, method=method)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        body = error.read().decode(errors="replace")
        raise RuntimeError(f"spark-runner {method} {path}: {error.code} {body}") from None


@task(retries=2, retry_delay=timedelta(minutes=30), execution_timeout=timedelta(hours=6))
def run_job(job: str) -> None:
    run_id = call("POST", f"/runs/{job}")["id"]
    log.info("run %s", run_id)
    while (status := call("GET", f"/runs/{run_id}"))["state"] == "running":
        time.sleep(POLL_S)
    for line in status["log"]:
        log.info("%s", line)
    if status["state"] != "success":
        raise RuntimeError(f"{run_id} failed with exit code {status['returncode']}")


@dag(
    schedule="0 2 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["spark", "batch"],
    doc_md=__doc__,
)
def spark_batch():
    previous = None
    for job in JOBS:
        current = run_job.override(task_id=job)(job)
        if previous is not None:
            previous >> current
        previous = current


spark_batch()
