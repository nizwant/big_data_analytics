#!/usr/bin/env bash
# Replays the stage data cached by deploy/seed_dev_from_stage.sh into dev Kafka, to run the speed layer jobs
# on it. Only the topics replay_cran_mirror_logs_clean, replay_cran_mirror_package_downloads and
# replay_github_repo_updates_clean are written (one partition each, to keep the order).
#
# Usage: deploy/replay_to_kafka.sh [options]
#   --topics-only    create the replay topics and exit (do this before starting the jobs)
#   --fresh          delete the replay topics first; without it, a second replay duplicates every record.
#                    Restart the speed layer jobs afterwards.
#   --hour-sleep S   seconds per hour of data (default 1: 14 days in about 6 minutes; 0: as fast as possible)
#   --hours N        only the first N hours
#   --cache DIR      default ~/.cache/bigdata-stage-seed
#
# The speed layer jobs on the replay:
#   KAFKA_TOPIC_PREFIX=replay_ CASSANDRA_KEYSPACE=cran_analytics_replay RT_STARTUP=earliest \
#     docker compose --profile speed up -d --no-deps --no-recreate flink-rt-mirror-minute-job \
#     flink-rt-top-packages-job flink-rt-surge-job flink-rt-releases-job
# The producer runs in a throwaway python container, which installs its three libraries from PyPI.
set -euo pipefail

cd "$(dirname "$0")/.."

FRESH=0
TOPICS_ONLY=0
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/bigdata-stage-seed"
ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --fresh) FRESH=1; shift ;;
    --topics-only) TOPICS_ONLY=1; shift ;;
    --cache) CACHE=$2; shift 2 ;;
    --hour-sleep|--hours) ARGS+=("$1" "$2"); shift 2 ;;
    -h|--help) sed -n '2,/^set -euo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; exit 1 ;;
  esac
done

KAFKA=(docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092)
for topic in replay_cran_mirror_logs_clean replay_cran_mirror_package_downloads replay_github_repo_updates_clean; do
  if [ "$FRESH" -eq 1 ]; then
    "${KAFKA[@]}" --delete --if-exists --topic "$topic"
    for _ in $(seq 30); do "${KAFKA[@]}" --list | grep -qx "$topic" || break; sleep 2; done
  fi
  "${KAFKA[@]}" --create --if-not-exists --topic "$topic" --partitions 1
done
[ "$TOPICS_ONLY" -eq 1 ] && exit 0

[ -d "$CACHE/clean" ] || { echo "No cache at $CACHE: run deploy/seed_dev_from_stage.sh first" >&2; exit 1; }
PROJECT=$(docker compose config --format json | python3 -c 'import sys, json; print(json.load(sys.stdin)["name"])')
docker run --rm --network "${PROJECT}_default" \
  -v "$CACHE:/cache:ro" -v "$PWD/schemas:/schemas:ro" -v "$PWD/deploy/replay_to_kafka.py:/replay.py:ro" \
  python:3.12-slim sh -c 'pip install -q --root-user-action=ignore confluent-kafka fastavro pyarrow && exec python /replay.py "$@"' \
  replay "${ARGS[@]}"
