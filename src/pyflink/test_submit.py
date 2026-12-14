"""Unit tests of submit.py: the JobManager's REST API and `flink run` are faked.

    python -m pytest src/pyflink/test_submit.py     (needs pytest only; no Flink)
"""

import pytest

import submit

ARGS = ["-m", "jobmanager:8081", "-py", "/opt/jobs/cran_logs_ingest.py"]


class FakeJobManager:
    """Jobs as {jid: [name, state]}; a cancel moves a job to CANCELED after `cancel_polls` reads of the job list."""

    def __init__(self, jobs, cancel_polls=1, ignore_cancel=False):
        self.jobs = {jid: list(v) for jid, v in jobs.items()}
        self.cancel_polls = cancel_polls
        self.ignore_cancel = ignore_cancel
        self.cancelled = []
        self.pending = {}

    def request(self, url, method="GET"):
        assert url.startswith("http://jobmanager:8081/")
        if url.endswith("/jobs/overview"):
            for jid in list(self.pending):
                self.pending[jid] -= 1
                if self.pending[jid] <= 0:
                    self.jobs[jid][1] = "CANCELED"
                    del self.pending[jid]
            return {"jobs": [{"jid": j, "name": n, "state": s} for j, (n, s) in self.jobs.items()]}
        if method == "PATCH" and url.endswith("?mode=cancel"):
            jid = url.split("/jobs/")[1].split("?")[0]
            self.cancelled.append(jid)
            if not self.ignore_cancel:
                self.jobs[jid][1] = "CANCELLING"
                self.pending[jid] = self.cancel_polls
            return None
        raise AssertionError(f"unexpected request {method} {url}")


@pytest.fixture
def run(monkeypatch):
    """Runs submit.main() against a fake JobManager; returns (fake, the argv given to execvp)."""

    def go(jm, args=ARGS):
        execs = []
        clock = [0.0]
        monkeypatch.setattr(submit, "request", jm.request)
        monkeypatch.setattr(submit.os, "execvp", lambda f, argv: execs.append((f, argv)))
        monkeypatch.setattr(submit.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
        monkeypatch.setattr(submit.time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(submit.sys, "argv", ["submit.py", *args])
        submit.main()
        return execs

    return go


def test_no_live_job_submits(run):
    jm = FakeJobManager({})
    assert run(jm) == [("flink", ["flink", "run", *ARGS])]
    assert jm.cancelled == []


def test_live_copy_is_cancelled_before_the_submit(run):
    jm = FakeJobManager({"a1": ("cran_logs_ingest", "RUNNING")}, cancel_polls=3)
    execs = run(jm)
    assert jm.cancelled == ["a1"]
    assert jm.jobs["a1"][1] == "CANCELED"  # it waited until the old copy ended
    assert execs == [("flink", ["flink", "run", *ARGS])]


def test_restarting_copy_is_cancelled_too(run):
    jm = FakeJobManager({"a1": ("cran_logs_ingest", "RESTARTING")})
    run(jm)
    assert jm.cancelled == ["a1"]


def test_other_jobs_and_finished_copies_are_left_alone(run):
    jm = FakeJobManager({
        "b1": ("cran_package_downloads", "RUNNING"),
        "b2": ("github_events_ingest", "RUNNING"),
        "b3": ("insert-into_default_catalog.default_database.clean_kafka", "RUNNING"),  # unnamed (pre-guard) job
        "b4": ("cran_logs_ingest", "CANCELED"),
        "b5": ("cran_logs_ingest", "FAILED"),
        "b6": ("cran_logs_ingest", "FINISHED"),
    })
    assert len(run(jm)) == 1
    assert jm.cancelled == []


def test_name_is_the_script_name_also_with_other_flink_args(run):
    args = ["-m", "jobmanager:8081", "-p", "1", "-py", "/opt/jobs/github_events_ingest.py"]
    jm = FakeJobManager({"c1": ("github_events_ingest", "RUNNING"), "c2": ("cran_logs_ingest", "RUNNING")})
    assert run(jm, args) == [("flink", ["flink", "run", *args])]
    assert jm.cancelled == ["c1"]


def test_copy_that_does_not_end_stops_the_container(run):
    jm = FakeJobManager({"a1": ("cran_logs_ingest", "RUNNING")}, ignore_cancel=True)
    with pytest.raises(SystemExit) as exc:
        run(jm)
    assert "still live" in str(exc.value.code)  # a message, so the exit status is 1


@pytest.mark.parametrize("args", [["-py", "/opt/jobs/x.py"], ["-m", "jobmanager:8081"], ["-m"]])
def test_missing_arguments_stop_the_container(run, args):
    with pytest.raises(SystemExit):
        run(FakeJobManager({}), args)
