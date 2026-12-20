#!/usr/bin/env bash
# Prints the id of the live Flink job of one kind, to check it or to cancel it by hand.
# Usage: deploy/flink_job_id.sh <flink host:port> <kind> [--cancel]
#   deploy/flink_job_id.sh 10.0.10.111:8081 cran-logs            # prints the id
#   deploy/flink_job_id.sh 10.0.10.111:8081 cran-logs --cancel   # cancels it (the same as Cancel Job in the UI)
# The host is the VM's address (BIND_ADDRESS in the env file); on dev it is localhost:8081.
# Kinds: cran-logs, package-downloads, github, or the name of any job's script without .py
# (e.g. cran_logs_ingest), which is the job's name.
#
# A job container cancels the old copy of its job by itself when it starts (src/pyflink/submit.py), so this
# is not needed to restart or recreate one. It is for checks, and for jobs submitted before the jobs had
# names: those are recognised by their plan instead (once, at the first rollout of submit.py, see
# deploy/README.md). To cancel by hand, stop the job's container first, or it resubmits the job at once.
set -euo pipefail

usage="usage: $0 <host:port> cran-logs|package-downloads|github|<script name> [--cancel]"
host="${1:?$usage}"
kind="${2:?$usage}"

ids=$(python3 - "$host" "$kind" <<'PY'
import json, sys, urllib.request

host, kind = sys.argv[1:3]
# The short kinds and the job names (= script names, set as pipeline.name by every job).
NAMES = {"cran-logs": "cran_logs_ingest", "package-downloads": "cran_package_downloads", "github": "github_events_ingest"}
name = NAMES.get(kind, kind)
get = lambda path: json.load(urllib.request.urlopen(f"http://{host}{path}", timeout=10))


def legacy_name(jid):
    # Jobs submitted before they had names are called insert-into_…; tell them apart by their plan.
    plan = " ".join(n["description"] for n in get(f"/jobs/{jid}/plan")["plan"]["nodes"]).lower()
    return ("github_events_ingest" if "github" in plan
            else "cran_package_downloads" if "package_downloads" in plan
            else "cran_logs_ingest")


for job in get("/jobs/overview")["jobs"]:
    if job["state"] not in ("RUNNING", "RESTARTING", "CREATED", "INITIALIZING"):
        continue
    this = legacy_name(job["jid"]) if job["name"].startswith("insert-into_") else job["name"]
    if this == name:
        print(job["jid"])
PY
)

[[ -n "$ids" ]] || { echo "no live $kind job on $host" >&2; exit 1; }
for id in $ids; do
  if [[ "${3:-}" == "--cancel" ]]; then
    curl -fsS -o /dev/null -X PATCH "http://$host/jobs/$id?mode=cancel" && echo "cancelling $id"
  else
    echo "$id"
  fi
done
