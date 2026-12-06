#!/usr/bin/env bash
# Creates the HDFS directory layout. Idempotent; safe to re-run.
# Extra arguments are passed to `docker compose`, e.g.:
#   deploy/hdfs_init.sh --env-file deploy/prod.env
set -euo pipefail

cd "$(dirname "$0")/.."

DIRS=(
  /data/raw/cran_mirror_logs
  /data/raw/cran_mirror_logs_bad
  /data/raw/github_repo_updates
  /data/raw/github_repo_updates_bad
  /data/raw/github_repo_list
  /data/raw/crantogit
  /data/ref/github_account_types
  /data/ref/geoip
  /data/clean/cran_mirror_logs
  /data/clean/cran_mirror_package_downloads
  /data/clean/github_repo_updates
  /data/batch
  /airflow/logs
  /spark/event-logs
  /spark/driver-logs
)

echo "Waiting for HDFS to leave safe mode..."
docker compose "$@" exec -T namenode hdfs dfsadmin -safemode wait

docker compose "$@" exec -T namenode hdfs dfs -mkdir -p "${DIRS[@]}"
docker compose "$@" exec -T namenode hdfs dfs -ls -R /data /airflow /spark
