#!/usr/bin/env bash
# Integration test of the live minute counts (src/pyflink/rt_mirror_minute.py), on a stack of its own: the Compose
# project "speedtest", without published ports, removed at the end. A running dev stack is not touched. It needs about
# 4 GB of free memory and builds src/pyflink as speedtest/pyflink. Steps:
#   1. the sample hour, moved to 80 to 20 minutes ago, is in Kafka before the job starts (it reads back one hour);
#   2. 40 s of live requests, with late ones for old minutes: the delay until each is in the table;
#   3. every row equals a count made without Flink, and the minute the job started in is not written;
#   4. the job container is restarted: the job reads the hour again and the rows are still equal.
# The log goes to deliverables/test_logs/speed_layer/. Run from anywhere: tests/speed_layer/run_test.sh [--keep]
set -euo pipefail
cd "$(dirname "$0")/../.."

LOGS=deliverables/test_logs/speed_layer
P=(--project-directory "$PWD" -p speedtest -f docker-compose.yml -f tests/speed_layer/compose.yml --profile speed)
DC=(docker compose "${P[@]}")
mkdir -p "$LOGS"
exec > >(tee "$LOGS/summary.log") 2>&1
[ "${1:-}" = --keep ] || trap '"${DC[@]}" down -v --remove-orphans >/dev/null 2>&1' EXIT

step() { echo; echo "== $(date -u +%T) $*"; }
check() { "${DC[@]}" exec -T check python /test/check.py "$@"; }
# The id of the job, if exactly one copy is live and all its tasks run.
job_id() {
  "${DC[@]}" exec -T jobmanager curl -fsS http://localhost:8081/jobs/overview | python3 -c '
import json, sys
live = [j for j in json.load(sys.stdin)["jobs"] if j["state"] not in ("FINISHED", "CANCELED", "FAILED")]
if len(live) == 1 and live[0]["state"] == "RUNNING" and live[0]["tasks"]["running"] == live[0]["tasks"]["total"]:
    print(live[0]["jid"])'
}
wait_job() {  # wait_job [id of the old copy]
  local id
  for _ in $(seq 60); do
    id=$(job_id)
    [ -n "$id" ] && [ "$id" != "${1:-}" ] && { echo "job $id runs"; return; }
    sleep 1
  done
  echo "FAILED: the job does not run"; exit 1
}

step "start the stack"
"${DC[@]}" build -q jobmanager
"${DC[@]}" up -d --quiet-pull kafka cassandra jobmanager taskmanager check >/dev/null 2>&1
"${DC[@]}" exec -T check pip install -q --root-user-action=ignore confluent-kafka fastavro cassandra-driver &
PIP=$!
deploy/kafka_init.sh "${P[@]}" >/dev/null
"${DC[@]}" up -d --no-deps schema-registry >/dev/null 2>&1
deploy/schema_init.sh "${P[@]}" >/dev/null &
REGISTRY=$!
deploy/cassandra_init.sh "${P[@]}" >/dev/null
wait $PIP; wait $REGISTRY

step "1. history, then the job"
check history
"${DC[@]}" up -d --no-deps flink-rt-mirror-minute-job >/dev/null 2>&1
wait_job

step "2. live requests"
check live

step "3. the table against an independent count"
check compare

step "4. the job container restarted"
OLD=$(job_id)
SINCE=$(date +%s)
"${DC[@]}" restart flink-rt-mirror-minute-job >/dev/null 2>&1
wait_job "$OLD"
check rewritten "$SINCE"
check compare

echo; echo "PASSED"
