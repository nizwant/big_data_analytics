#!/usr/bin/env bash
# Prints the id of the RUNNING Flink job of one kind, for cancelling it before its container is recreated.
# Usage: deploy/flink_job_id.sh <flink host:port> cran-logs|package-downloads|github [--cancel]
#   deploy/flink_job_id.sh 10.0.10.111:8081 cran-logs            # prints the id
#   deploy/flink_job_id.sh 10.0.10.111:8081 cran-logs --cancel   # cancels it (the same as Cancel Job in the UI)
# The host is the VM's address (BIND_ADDRESS in the env file); on dev it is localhost:8081.
# Stop the job's container first (see deploy/README.md), or it resubmits the job at once.
set -euo pipefail

host="${1:?usage: $0 <host:port> cran-logs|package-downloads|github [--cancel]}"
kind="${2:?usage: $0 <host:port> cran-logs|package-downloads|github [--cancel]}"

ids=$(python3 - "$host" "$kind" <<'PY'
import json, sys, urllib.request

host, kind = sys.argv[1:3]
get = lambda path: json.load(urllib.request.urlopen(f"http://{host}{path}", timeout=10))
for job in get("/jobs/overview")["jobs"]:
    if job["state"] not in ("RUNNING", "RESTARTING", "CREATED", "INITIALIZING"):
        continue
    plan = " ".join(n["description"] for n in get(f"/jobs/{job['jid']}/plan")["plan"]["nodes"]).lower()
    this = "github" if "github" in plan else "package-downloads" if "package_downloads" in plan else "cran-logs"
    if this == kind:
        print(job["jid"])
PY
)

[[ -n "$ids" ]] || { echo "no running $kind job on $host" >&2; exit 1; }
for id in $ids; do
  if [[ "${3:-}" == "--cancel" ]]; then
    curl -fsS -X PATCH "http://$host/jobs/$id?mode=cancel" && echo "cancelling $id"
  else
    echo "$id"
  fi
done
