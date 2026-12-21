"""Runs the batch jobs for the Airflow DAG spark_batch, in the service spark-runner.

The driver of a PySpark job must run the same Python as the executors, so it runs in a container of
the Spark image, not in Airflow. This is the small HTTP server Airflow asks to do that. It is only
reachable inside the Docker network and starts nothing but the jobs in JOBS:

  POST /runs/<job>   starts spark-submit of /opt/jobs/<job>.py and answers {"id": ...}. If that job
                     is already running, its id (a retried task picks the run up again). 409 while
                     another job runs, here or anywhere on the cluster: a job reading the Flink
                     zones during a compaction can count rows twice.
  GET  /runs/<id>    {"state": "running" | "success" | "failed", "log": [...]}
  GET  /health       200

Runs are forgotten when the container restarts, which also ends the job.
Standard library only, tests: tests/test_job_runner.py.
"""

import collections
import json
import os
import subprocess
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

JOBS = (
    "compact_hdfs",
    "package_daily_downloads",
    "geo_daily_downloads",
    "package_aggregates",
    "mirror_aggregates",
    "data_quality",
    "release_lag",
)
PORT = 8077
MASTER_JSON = "http://spark-master:8080/json/"
LOG_DIR = "/tmp/job-runs"
LOG_LINES = 40


def active_apps() -> list[str]:
    with urllib.request.urlopen(MASTER_JSON, timeout=10) as response:
        return [app["name"] for app in json.load(response)["activeapps"]]


def spark_submit(job: str) -> list[str]:
    return ["/opt/spark/bin/spark-submit", f"/opt/jobs/{job}.py"]


class Runner:
    def __init__(self, command=spark_submit, apps=active_apps, log_dir=LOG_DIR):
        self._command = command
        self._apps = apps
        self._log_dir = log_dir
        self._runs = {}  # id -> (job, process, log path)
        self._lock = threading.Lock()

    def start(self, job: str) -> tuple[int, dict]:
        if job not in JOBS:
            return 404, {"error": f"unknown job {job}"}
        with self._lock:
            for run_id, (other, process, _) in self._runs.items():
                if process.poll() is None:
                    if other == job:
                        return 200, {"id": run_id}
                    return 409, {"error": f"{other} is running"}
            try:
                busy = self._apps()
            except OSError as error:
                return 503, {"error": f"Spark master not reachable: {error}"}
            if busy:
                return 409, {"error": "Spark is running " + ", ".join(busy)}
            run_id = f"{job}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
            os.makedirs(self._log_dir, exist_ok=True)
            path = os.path.join(self._log_dir, run_id + ".log")
            with open(path, "wb") as log:
                process = subprocess.Popen(self._command(job), stdout=log, stderr=subprocess.STDOUT)
            self._runs[run_id] = (job, process, path)
            print(f"job_runner: started {run_id}", flush=True)
            return 201, {"id": run_id}

    def status(self, run_id: str) -> tuple[int, dict]:
        if run_id not in self._runs:
            return 404, {"error": f"unknown run {run_id}"}
        job, process, path = self._runs[run_id]
        code = process.poll()
        state = "running" if code is None else "success" if code == 0 else "failed"
        # The job's own log lines; all of the end of the log when it failed, for the traceback.
        with open(path, errors="replace") as log:
            lines = (line.rstrip("\n") for line in log)
            if state != "failed":
                lines = (line for line in lines if f" {job}: " in line)
            tail = list(collections.deque(lines, LOG_LINES))
        return 200, {"state": state, "returncode": code, "log": tail}


def handler(runner: Runner) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def _answer(self, status: int, body: dict) -> None:
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/health":
                self._answer(200, {"ok": True})
            elif self.path.startswith("/runs/"):
                self._answer(*runner.status(self.path.removeprefix("/runs/")))
            else:
                self._answer(404, {"error": "not found"})

        def do_POST(self):
            if self.path.startswith("/runs/"):
                self._answer(*runner.start(self.path.removeprefix("/runs/")))
            else:
                self._answer(404, {"error": "not found"})

        def log_message(self, *args):  # no line per poll and health check
            pass

    return Handler


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", PORT), handler(Runner())).serve_forever()
