#!/usr/bin/env bash
# Integration test of the two TaskManagers and of the job guard (src/pyflink/submit.py), on a started dev stack
# with the three Flink jobs running from this branch (`--profile github` for the GitHub job; the poller is not
# needed) and the log generator on (deploy/dev_start_logs.sh). The test starts taskmanager2 (profile ha) if it is
# not running, and recreates the health service with HEALTH_EXPECT_TASKMANAGERS=2 if it expects fewer. Steps:
#   1. preflight: 2 TaskManagers, 14 slots, one RUNNING job per name, /health/flink OK;
#   2. `docker compose restart` of a job container: the old copy is cancelled before the new one is submitted;
#   3. `up -d --no-deps --force-recreate` of a job container: the same;
#   4. a job submitted before the jobs had names (simulated: the GitHub job without its pipeline.name line):
#      starting its container leaves two copies (negative control); the one-time rollout procedure of
#      deploy/README.md (stop, deploy/flink_job_id.sh --cancel, up) leaves one;
#   5. taskmanager2 stopped: its jobs restart on taskmanager, /health/flink is WARN; started again: OK;
#   6. data still flows through the clean topics.
# A monitor polls the JobManager every 2 s for the whole run; no name may ever have two live jobs.
# Logs go to deliverables/test_logs/flink_restart/. Run from the repository root:
#   tests/flink_restart/run_test.sh
# The test cancels and resubmits the dev jobs; each restart reprocesses up to one checkpoint interval (60 s).
set -euo pipefail
cd "$(dirname "$0")/../.."

FLINK=${FLINK:-localhost:8081}
HEALTH=${HEALTH:-localhost:8099}
LOGS=deliverables/test_logs/flink_restart
DC=(docker compose --profile github --profile ha)
WORK=$(mktemp -d)
mkdir -p "$LOGS"
rm -f "$LOGS"/*.log

log() { echo "$*" | tee -a "$LOGS/summary.log"; }
step() { log ""; log "== $*"; echo "$1" > "$WORK/phase"; }
ok() { log "ok: $*"; }
fail() { log "FAILED: $*"; exit 1; }

# Live (not finished) jobs as "jid state name", one per line.
jobs_live() {
  curl -fsS "http://$FLINK/jobs/overview" | python3 -c '
import json, sys
for j in json.load(sys.stdin)["jobs"]:
    if j["state"] not in ("FINISHED", "CANCELED", "FAILED"):
        print(j["jid"], j["state"], j["name"])'
}
running_jid() { jobs_live | awk -v n="$1" '$2 == "RUNNING" && $3 == n {print $1}'; }
live_count() { jobs_live | awk -v n="$1" '$3 == n' | wc -l; }
job_state() { curl -fsS "http://$FLINK/jobs/$1" | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"])'; }
overview() { curl -fsS "http://$FLINK/overview" | python3 -c "import json,sys; print(json.load(sys.stdin)['$1'])"; }
health_flink() { curl -s "http://$HEALTH/health/flink" | tail -n 1; }

# Waits until `cmd` succeeds, at most $1 seconds.
wait_until() {
  local limit=$1; shift
  local end=$((SECONDS + limit))
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < end)) || return 1
    sleep 3
  done
}
one_running() { [[ $(running_jid "$1" | wc -l) -eq 1 && $(live_count "$1") -eq 1 ]]; }
new_running() { local jid; jid=$(running_jid "$1"); [[ -n "$jid" && "$jid" != "$2" && $(live_count "$1") -eq 1 ]]; }
all_running() { for n in cran_logs_ingest cran_package_downloads github_events_ingest; do one_running "$n" || return 1; done; }

# Background monitor: the most live jobs any name had, per phase.
echo preflight > "$WORK/phase"
python3 - "$FLINK" "$WORK" > "$LOGS/monitor.log" 2>&1 <<'PY' &
import collections, json, sys, time, urllib.request
flink, work = sys.argv[1:3]
worst = {}
while True:
    try:
        phase = open(f"{work}/phase").read().strip()
        jobs = json.load(urllib.request.urlopen(f"http://{flink}/jobs/overview", timeout=5))["jobs"]
        live = collections.Counter(j["name"] for j in jobs if j["state"] not in ("FINISHED", "CANCELED", "FAILED"))
        for name, n in live.items():
            if n > worst.get((phase, name), 0):
                worst[(phase, name)] = n
                print(time.strftime("%H:%M:%S"), phase, name, n, flush=True)
        with open(f"{work}/worst.json", "w") as f:
            json.dump({f"{p}\t{n}": c for (p, n), c in worst.items()}, f)
    except Exception as e:  # noqa: BLE001 - a JobManager that does not answer is not a duplicate
        print(time.strftime("%H:%M:%S"), "monitor:", e, flush=True)
    time.sleep(2)
PY
MONITOR=$!
trap 'kill $MONITOR 2>/dev/null; docker rm -f flink-restart-test-legacy-submit >/dev/null 2>&1; rm -rf "$WORK"' EXIT

step preflight "2 TaskManagers, 14 slots, one RUNNING job per name"
if [[ $(overview taskmanagers) -lt 2 ]]; then
  log "starting taskmanager2 (profile ha)"
  "${DC[@]}" up -d --no-deps taskmanager2 2>&1 | tee -a "$LOGS/summary.log"
  wait_until 180 bash -c "[[ \$(curl -fsS http://$FLINK/overview | python3 -c 'import json,sys; print(json.load(sys.stdin)[\"taskmanagers\"])') -eq 2 ]]" \
    || fail "taskmanager2 did not register"
fi
if ! health_flink | grep -q "/2 TaskManagers"; then
  log "recreating health with HEALTH_EXPECT_TASKMANAGERS=2 (was: $(health_flink))"
  HEALTH_EXPECT_TASKMANAGERS=2 docker compose up -d --no-deps health 2>&1 | tee -a "$LOGS/summary.log"
  wait_until 60 bash -c "curl -s http://$HEALTH/health/flink | grep -q '/2 TaskManagers'" || fail "health did not come back"
fi
wait_until 180 all_running || fail "the three jobs are not RUNNING once each: $(jobs_live)"
[[ $(overview taskmanagers) -eq 2 && $(overview slots-total) -eq 14 ]] || fail "expected 2 TaskManagers and 14 slots"
jobs_live | tee -a "$LOGS/summary.log"
ok "2 TaskManagers, 14 slots, $(overview slots-available) free"
wait_until 60 bash -c "curl -s http://$HEALTH/health/flink | grep -q '^flink: ok.*2/2 TaskManagers'" \
  || fail "/health/flink: $(health_flink)"
ok "/health/flink: $(health_flink)"

step restart "docker compose restart of flink-cran-logs-job"
old=$(running_jid cran_logs_ingest)
"${DC[@]}" restart flink-cran-logs-job 2>&1 | tee -a "$LOGS/summary.log"
wait_until 240 new_running cran_logs_ingest "$old" || fail "no new RUNNING cran_logs_ingest: $(jobs_live)"
[[ $(job_state "$old") == CANCELED ]] || fail "the old copy $old is $(job_state "$old")"
docker compose logs --since 10m flink-cran-logs-job 2>&1 | grep "submit.py" | tee -a "$LOGS/summary.log"
docker compose logs --since 10m flink-cran-logs-job 2>&1 | grep -q "cancelling the running copy $old" \
  || fail "the container log does not show the cancel of $old"
ok "old copy $old CANCELED by the new container, new copy $(running_jid cran_logs_ingest) RUNNING"

step recreate "up -d --no-deps --force-recreate of flink-cran-package-downloads-job"
old=$(running_jid cran_package_downloads)
"${DC[@]}" up -d --no-deps --force-recreate flink-cran-package-downloads-job 2>&1 | tee -a "$LOGS/summary.log"
wait_until 240 new_running cran_package_downloads "$old" || fail "no new RUNNING cran_package_downloads: $(jobs_live)"
[[ $(job_state "$old") == CANCELED ]] || fail "the old copy $old is $(job_state "$old")"
docker compose logs --since 10m flink-cran-package-downloads-job 2>&1 | grep -q "cancelling the running copy $old" \
  || fail "the container log does not show the cancel of $old"
ok "old copy $old CANCELED by the new container, new copy $(running_jid cran_package_downloads) RUNNING"

step legacy "a job without a name (submitted before the guard), and the one-time rollout"
"${DC[@]}" stop flink-github-events-job 2>&1 | tee -a "$LOGS/summary.log"
deploy/flink_job_id.sh "$FLINK" github --cancel | tee -a "$LOGS/summary.log"
wait_until 120 bash -c "! deploy/flink_job_id.sh $FLINK github" || fail "the GitHub job did not end"
# The same job without its pipeline.name line, so Flink names it insert-into_…, as before the guard. The job
# script waits for its job to end even with -d, so the client runs in the background and is removed once the job
# runs (removing the client does not touch a detached job).
LEGACY=flink-restart-test-legacy-submit
docker rm -f "$LEGACY" >/dev/null 2>&1 || true
"${DC[@]}" run -d --no-deps --name "$LEGACY" --entrypoint bash flink-github-events-job -c '
  mkdir -p /tmp/legacy && cp /opt/jobs/kafka_options.py /tmp/legacy/ &&
  grep -v "pipeline.name" /opt/jobs/github_events_ingest.py > /tmp/legacy/github_events_ingest.py &&
  flink run -d -m jobmanager:8081 -p 1 -py /tmp/legacy/github_events_ingest.py' >/dev/null
legacy_up() { jobs_live | grep -q " RUNNING insert-into_"; }
wait_until 240 legacy_up || fail "the unnamed copy is not RUNNING: $(jobs_live)"
docker logs "$LEGACY" 2>&1 | grep "submitted with JobID" | tee -a "$LOGS/summary.log"
docker rm -f "$LEGACY" >/dev/null
legacy=$(deploy/flink_job_id.sh "$FLINK" github)
ok "unnamed copy $legacy RUNNING, found by deploy/flink_job_id.sh through its plan"
log "-- negative control: start the container without the rollout step"
"${DC[@]}" up -d --no-deps flink-github-events-job 2>&1 | tee -a "$LOGS/summary.log"
two_copies() { [[ $(deploy/flink_job_id.sh "$FLINK" github | wc -l) -eq 2 ]] && [[ -n $(running_jid github_events_ingest) ]]; }
wait_until 240 two_copies || fail "expected two copies of the GitHub job: $(jobs_live)"
jobs_live | tee -a "$LOGS/summary.log"
ok "two copies run side by side (the named one cannot see the unnamed one): the reason for the rollout step"
log "-- the rollout step of deploy/README.md: stop, cancel by kind, up"
"${DC[@]}" stop flink-github-events-job 2>&1 | tee -a "$LOGS/summary.log"
deploy/flink_job_id.sh "$FLINK" github --cancel | tee -a "$LOGS/summary.log"
wait_until 120 bash -c "! deploy/flink_job_id.sh $FLINK github" || fail "the GitHub jobs did not end"
"${DC[@]}" up -d --no-deps flink-github-events-job 2>&1 | tee -a "$LOGS/summary.log"
wait_until 240 one_running github_events_ingest || fail "no single RUNNING github_events_ingest: $(jobs_live)"
jobs_live | grep -q insert-into_ && fail "an unnamed job is still live: $(jobs_live)"
[[ $(deploy/flink_job_id.sh "$FLINK" github | wc -l) -eq 1 ]] || fail "more than one GitHub job"
ok "one named GitHub job $(running_jid github_events_ingest), no unnamed job left"

step tm_loss "taskmanager2 stopped and started again"
"${DC[@]}" stop taskmanager2 2>&1 | tee -a "$LOGS/summary.log"
wait_until 180 bash -c "[[ \$(curl -fsS http://$FLINK/overview | python3 -c 'import json,sys; print(json.load(sys.stdin)[\"taskmanagers\"])') -eq 1 ]]" \
  || fail "the JobManager still sees two TaskManagers"
wait_until 300 all_running || fail "the jobs did not come back on taskmanager: $(jobs_live)"
jobs_live | tee -a "$LOGS/summary.log"
ok "1 TaskManager, $(overview slots-total) slots, all three jobs RUNNING again"
wait_until 60 bash -c "curl -s http://$HEALTH/health/flink | grep -q '^flink: warn.*1/2 TaskManagers'" \
  || fail "/health/flink should warn: $(health_flink)"
ok "/health/flink: $(health_flink)"
"${DC[@]}" start taskmanager2 2>&1 | tee -a "$LOGS/summary.log"
wait_until 180 bash -c "[[ \$(curl -fsS http://$FLINK/overview | python3 -c 'import json,sys; print(json.load(sys.stdin)[\"taskmanagers\"])') -eq 2 ]]" \
  || fail "taskmanager2 did not register again"
wait_until 60 bash -c "curl -s http://$HEALTH/health/flink | grep -q '^flink: ok.*2/2 TaskManagers'" \
  || fail "/health/flink: $(health_flink)"
ok "2 TaskManagers, $(overview slots-available) of $(overview slots-total) slots free; /health/flink: $(health_flink)"

step data "the clean topics still grow"
offsets() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic "$1" \
    | awk -F: '{s += $3} END {print s}'
}
a1=$(offsets cran_mirror_logs_clean); b1=$(offsets cran_mirror_package_downloads)
sleep 90
a2=$(offsets cran_mirror_logs_clean); b2=$(offsets cran_mirror_package_downloads)
log "cran_mirror_logs_clean $a1 -> $a2, cran_mirror_package_downloads $b1 -> $b2 (90 s)"
((a2 > a1 && b2 > b1)) || fail "a clean topic did not grow (is the log generator running?)"
ok "both topics grew"

step done "monitor"
sleep 3
python3 - "$WORK/worst.json" <<'PY' | tee -a "$LOGS/summary.log"
import json, sys
worst = json.load(open(sys.argv[1]))
for key, n in sorted(worst.items()):
    print(f"  most live jobs at once  {key.replace(chr(9), '  ')}: {n}")
bad = {k: n for k, n in worst.items() if n > 1}
print("FAILED: a name had two live jobs" if bad else "ok: no name ever had two live jobs")
sys.exit(1 if bad else 0)
PY
log ""
log "PASSED"
