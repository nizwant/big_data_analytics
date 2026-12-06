#!/usr/bin/env bash
# Creates the Kafka topics. Idempotent; safe to re-run.
# The replication factor is the one the cluster is configured with (KAFKA_REPLICATION_FACTOR in
# the env file: 1 in dev, 3 with the `ha` profile), and the script waits until that many brokers
# are up, because a topic cannot be created with more replicas than there are brokers.
# Extra arguments are passed to `docker compose`, e.g.:
#   deploy/kafka_init.sh --env-file deploy/prod.env
# Retention of the data topics: KAFKA_RETENTION_DAYS from the env file given with --env-file (or from the
# shell), default 7 (the Kafka default). It is set per topic with --alter, which takes effect at once and
# needs no restart, so changing the value in the env file and re-running this script is how to change it.
set -euo pipefail

cd "$(dirname "$0")/.."

TOPICS=(cran_mirror_logs cran_mirror_logs_clean cran_mirror_package_downloads github_repo_updates github_repo_updates_clean github_repo_list)
# github_repo_list has its own retention below; the schema registry topic is compacted.
DATA_TOPICS=(cran_mirror_logs cran_mirror_logs_clean cran_mirror_package_downloads github_repo_updates github_repo_updates_clean)
PARTITIONS=3
BIN=/opt/kafka/bin

echo "Waiting for Kafka..."
for _ in $(seq 60); do
  docker compose "$@" exec -T kafka $BIN/kafka-topics.sh --bootstrap-server kafka:19092 --list >/dev/null 2>&1 && break
  sleep 5
done

# From the container's own configuration, so this script needs no copy of the env file.
RF=$(docker compose "$@" exec -T kafka printenv KAFKA_DEFAULT_REPLICATION_FACTOR 2>/dev/null | tr -d '\r' || true)
RF=${RF:-1}

echo "Waiting for $RF broker(s)..."
for _ in $(seq 60); do
  BROKERS=$(docker compose "$@" exec -T kafka $BIN/kafka-broker-api-versions.sh --bootstrap-server kafka:19092 2>/dev/null | grep -c ' (id: ' || true)
  [ "${BROKERS:-0}" -ge "$RF" ] && break
  sleep 5
done
if [ "${BROKERS:-0}" -lt "$RF" ]; then
  echo "Only ${BROKERS:-0} of $RF brokers are up; not creating topics." >&2
  exit 1
fi

KAFKA_TOPICS=(docker compose "$@" exec -T kafka $BIN/kafka-topics.sh --bootstrap-server kafka:19092)

for topic in "${TOPICS[@]}"; do
  "${KAFKA_TOPICS[@]}" --create --if-not-exists \
    --topic "$topic" --partitions "$PARTITIONS" --replication-factor "$RF"
done
# Storage of the schema registry (see docker-compose.yml). The registry requires exactly
# one partition and a compacted topic, so schemas are never expired.
"${KAFKA_TOPICS[@]}" --create --if-not-exists \
  --topic _schemas --partitions 1 --replication-factor "$RF" \
  --config cleanup.policy=compact

retention_days=${KAFKA_RETENTION_DAYS:-}
prev=""
for arg in "$@"; do
  if [ "$prev" = "--env-file" ] && [ -f "$arg" ]; then
    value=$(grep -h '^KAFKA_RETENTION_DAYS=' "$arg" | tail -1 | cut -d= -f2- || true)
    [ -n "$value" ] && retention_days=$value
  fi
  prev=$arg
done
retention_days=${retention_days:-7}
case "$retention_days" in
  ''|*[!0-9]*|0) echo "KAFKA_RETENTION_DAYS must be a whole number of days, not '$retention_days'" >&2; exit 1 ;;
esac
retention_ms=$((retention_days * 86400000))
for topic in "${DATA_TOPICS[@]}"; do
  docker compose "$@" exec -T kafka $BIN/kafka-configs.sh --bootstrap-server kafka:19092 \
    --alter --entity-type topics --entity-name "$topic" --add-config "retention.ms=$retention_ms" >/dev/null
done
echo "Retention of the data topics: $retention_days days"

# The GitHub poller and the DAG github_watchlist read all of github_repo_list to find the newest
# complete watch-list snapshot; 30 days (instead of the broker's 7) keep one even if the daily
# build fails for weeks. Set with --alter, so it also applies to an existing topic.
docker compose "$@" exec -T kafka $BIN/kafka-configs.sh --bootstrap-server kafka:19092 \
  --alter --entity-type topics --entity-name github_repo_list --add-config retention.ms=2592000000

# --if-not-exists leaves an existing topic as it is, so a topic made before the cluster had
# $RF nodes keeps its old replication factor; say so instead of silently running unprotected.
for topic in "${TOPICS[@]}" _schemas; do
  have=$("${KAFKA_TOPICS[@]}" --describe --topic "$topic" | head -1 | grep -o 'ReplicationFactor: [0-9]*' | grep -o '[0-9]*$' || true)
  if [ -n "$have" ] && [ "$have" != "$RF" ]; then
    echo "WARNING: $topic has replication factor $have, the cluster is configured for $RF" >&2
    echo "         (raise it with kafka-reassign-partitions.sh; this script does not change it)" >&2
  fi
done

"${KAFKA_TOPICS[@]}" --list
