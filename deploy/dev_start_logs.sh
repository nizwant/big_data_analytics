#!/usr/bin/env bash
# Step 2 (DEV ONLY): starts the fake mirror log generator (about 4 events/s to the topic cran_mirror_logs).
# Never on stage or prod: there Filebeat on the mirror fills the topic, and fake lines would mix with real ones.
# Run deploy/up.sh first. Stop it with: docker compose --profile dev stop mirror-log-generator
set -euo pipefail

cd "$(dirname "$0")/.."

docker compose "$@" --profile dev up -d --no-deps --build mirror-log-generator
