import json
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

import pytest

from job_runner import Runner, handler


def script(code):
    return lambda job: [sys.executable, "-c", code.replace("JOB", job)]


def wait(runner, run_id):
    for _ in range(200):
        _, body = runner.status(run_id)
        if body["state"] != "running":
            return body
        time.sleep(0.05)
    raise AssertionError("still running")


@pytest.fixture
def make(tmp_path):
    def build(code="pass", apps=lambda: []):
        return Runner(command=script(code), apps=apps, log_dir=str(tmp_path))

    return build


def test_success_returns_the_jobs_own_lines(make):
    runner = make("print('noise'); print('INFO JOB: merged 3 files')")
    status, body = runner.start("compact_hdfs")
    assert status == 201
    done = wait(runner, body["id"])
    assert done["state"] == "success"
    assert done["log"] == ["INFO compact_hdfs: merged 3 files"]


def test_failure_returns_the_end_of_the_log(make):
    runner = make("print('Traceback'); raise SystemExit(3)")
    done = wait(runner, runner.start("compact_hdfs")[1]["id"])
    assert (done["state"], done["returncode"]) == ("failed", 3)
    assert done["log"] == ["Traceback"]


def test_one_job_at_a_time_and_the_same_job_is_picked_up_again(make):
    runner = make("import time; time.sleep(1)")
    first = runner.start("compact_hdfs")[1]["id"]
    assert runner.start("compact_hdfs") == (200, {"id": first})
    assert runner.start("geo_daily_downloads")[0] == 409
    wait(runner, first)
    assert runner.start("geo_daily_downloads")[0] == 201


def test_refuses_while_the_cluster_is_busy_or_unreachable(make):
    assert make(apps=lambda: ["heavy_clients"]).start("compact_hdfs")[0] == 409

    def down():
        raise OSError("refused")

    assert make(apps=down).start("compact_hdfs")[0] == 503


def test_only_the_listed_jobs(make):
    runner = make()
    assert runner.start("../../etc/passwd")[0] == 404
    assert runner.start("mlflow_check")[0] == 404
    assert runner.status("nope")[0] == 404


def test_over_http(make):
    runner = make("print('INFO JOB: done')")
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(runner))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}"
    try:
        request = urllib.request.Request(f"{url}/runs/compact_hdfs", method="POST")
        run_id = json.load(urllib.request.urlopen(request))["id"]
        wait(runner, run_id)
        assert json.load(urllib.request.urlopen(f"{url}/runs/{run_id}"))["state"] == "success"
        assert urllib.request.urlopen(f"{url}/health").status == 200
        with pytest.raises(urllib.error.HTTPError):
            urllib.request.urlopen(f"{url}/other")
    finally:
        server.shutdown()
