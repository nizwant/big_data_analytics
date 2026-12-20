"""Submits a Flink job after cancelling any copy of it that is still live in the cluster.

A job container runs `flink run`, which stays attached to its job, but stopping, restarting
or recreating the container does not cancel the job: the new container submits a second
copy, and with free slots both copies run and write everything twice. So a job container
owns its job. Before submitting, this cancels every live job with the same name; a job is
named after its script file (each job sets pipeline.name to it). The new copy resumes from
the Kafka offsets committed at the old one's last checkpoint, so it redoes up to one
checkpoint interval of work: at least once, as after any restart.

If the new job then fails to start (for example its columns no longer match the schema),
nothing runs until that is fixed. The container keeps restarting, which shows in `docker ps`,
the health endpoint and deploy/inspect.sh.

The container's command: python3 /opt/jobs/submit.py <flink run arguments>. The arguments
must contain -m <JobManager host:port> and -py <job script>.
"""

import json
import os
import sys
import time
import urllib.request

CANCEL_TIMEOUT_S = 120
TERMINAL_STATES = {"FINISHED", "CANCELED", "FAILED"}


def arg_after(args: list[str], flag: str) -> str:
    try:
        return args[args.index(flag) + 1]
    except (ValueError, IndexError):
        sys.exit(f"submit.py: the flink run arguments need {flag} <value>: {args}")


def request(url: str, method: str = "GET"):
    with urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=10) as response:
        body = response.read()
    return json.loads(body) if body else None


def live_jobs(rest_url: str, name: str) -> list[str]:
    jobs = request(f"{rest_url}/jobs/overview")["jobs"]
    return [j["jid"] for j in jobs if j["name"] == name and j["state"] not in TERMINAL_STATES]


def main() -> None:
    args = sys.argv[1:]
    rest_url = "http://" + arg_after(args, "-m")
    name = os.path.splitext(os.path.basename(arg_after(args, "-py")))[0]

    for jid in live_jobs(rest_url, name):
        print(f"submit.py: cancelling the running copy {jid} of {name}", flush=True)
        request(f"{rest_url}/jobs/{jid}?mode=cancel", method="PATCH")
    deadline = time.monotonic() + CANCEL_TIMEOUT_S
    while live_jobs(rest_url, name):
        if time.monotonic() > deadline:
            sys.exit(f"submit.py: {name} is still live {CANCEL_TIMEOUT_S} s after the cancel")
        time.sleep(2)

    print(f"submit.py: submitting {name}", flush=True)
    os.execvp("flink", ["flink", "run", *args])


if __name__ == "__main__":
    main()
