#!/usr/bin/env bash
# Integration test of the compaction job (src/spark/jobs/compact_hdfs.py) on a started dev stack
# (namenode, a datanode, spark-master, spark-worker1). It works on a copy of the 8 Flink zones in
# HDFS /compaction_test/data, so /data is not changed, and runs the job from the working tree
# (src/spark/jobs mounted over the image's /opt/jobs). Steps:
#   1. copy the zones; 2. snapshot them; 3. dry run;
#   4. a run killed (kill -9 of every process in its container) right after it staged
#      clean/cran_mirror_logs, i.e. during that zone's swap;
#   5. a new run must refuse while the killed run's lock exists (exit code 2);
#   6. lock deleted: the next run must replay the journal and compact the rest;
#   7. compare with the snapshot (verify.py);
#   8. late files: an original Flink file copied back into two compacted hours (text and Parquet),
#      one more run, compare again;
#   9. delete the copy.
# Logs go to deliverables/test_logs/compaction/. Run from the repository root with a Python that has
# pyarrow and pandas (the venv of tests/e2e/requirements.txt):
#   PYTHON=.venv/bin/python tests/compaction/run_test.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

TEST_ROOT=/compaction_test/data
LOGS=deliverables/test_logs/compaction
PYTHON=${PYTHON:-python3}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
mkdir -p "$LOGS"
rm -f "$LOGS"/*.log

nn() { docker compose exec -T namenode "$@"; }
job() {
  docker compose --profile spark-jobs run --rm --no-deps -v "$PWD/src/spark/jobs:/opt/jobs:ro" \
    -e HDFS_ROOT="hdfs://namenode:8020$TEST_ROOT" "$@" spark-compact-hdfs
}
fail() { echo "FAILED: $*" | tee -a "$LOGS/summary.log"; exit 1; }
step() { echo "== $*" | tee -a "$LOGS/summary.log"; }

# Local copy of the test root (without the job's work directory), via tar from the namenode container.
snapshot() {
  mkdir -p "$1"
  nn bash -c "rm -rf /tmp/snap && mkdir /tmp/snap && hdfs dfs -get $TEST_ROOT /tmp/snap/ && tar -C /tmp/snap -cf - data && rm -rf /tmp/snap" \
    | tar -xf - -C "$1"
  rm -rf "$1/data/.compaction"
}
# Modification times (ms) of the text zones' files, which decide the order the job joins them in.
mtimes() {
  nn bash -s -- "$TEST_ROOT" > "$1" <<'EOF'
for d in $(hdfs dfs -ls -C -d "$1/raw/{cran_mirror_logs,github_repo_updates,github_repo_list}/dt=*/hr=*"); do
  hdfs dfs -stat "%Y %b %n" "$d/*" | sed "s|^|$d |"
done
EOF
}

step "1. copy the Flink zones to $TEST_ROOT"
nn bash -s -- "$TEST_ROOT" > "$LOGS/1-copy.log" <<'EOF'
set -e
hdfs dfs -rm -r -f -skipTrash "$(dirname "$1")" > /dev/null
hdfs dfs -mkdir -p "$1/raw" "$1/clean"
for z in raw/cran_mirror_logs raw/cran_mirror_logs_bad raw/github_repo_updates raw/github_repo_updates_bad \
         raw/github_repo_list clean/cran_mirror_logs clean/cran_mirror_package_downloads clean/github_repo_updates; do
  hdfs dfs -cp -t 16 "/data/$z" "$1/$z"
  hdfs dfs -count "/data/$z" "$1/$z"
done
EOF
cat "$LOGS/1-copy.log"

step "2. snapshot"
snapshot "$WORK/before"
mtimes "$WORK/mtimes.txt"

step "3. dry run"
job -e COMPACT_DRY_RUN=1 > "$LOGS/3-dry-run.log" 2>&1
grep "compact_hdfs:" "$LOGS/3-dry-run.log" | tail -1

step "4. run killed during the swap of clean/cran_mirror_logs"
job --name compaction-test-killed > "$LOGS/4-killed.log" 2>&1 &
for _ in $(seq 1 3000); do
  grep -q "clean/cran_mirror_logs: staged" "$LOGS/4-killed.log" && break
  sleep 0.1
done
docker exec compaction-test-killed bash -c 'kill -9 -1' || true
wait || true
nn hdfs dfs -ls -R "$TEST_ROOT/.compaction" > "$LOGS/4-work-dir-after-kill.log"
nn bash -c "for d in \$(hdfs dfs -ls -C -d '$TEST_ROOT/clean/cran_mirror_logs/dt=*/hr=*'); do echo \"\$d \$(hdfs dfs -ls -C \$d | grep -c /part-) Flink files, \$(hdfs dfs -ls -C \$d | grep -c /compacted-) compacted\"; done" \
  > "$LOGS/4-partitions-after-kill.log"
cat "$LOGS/4-partitions-after-kill.log"
grep -q "/lock$" "$LOGS/4-work-dir-after-kill.log" || fail "the killed run left no lock"
grep -q "clean_cran_mirror_logs.json$" "$LOGS/4-work-dir-after-kill.log" || fail "the killed run left no journal"

step "5. a new run refuses while the lock exists"
rc=0; job > "$LOGS/5-locked.log" 2>&1 || rc=$?
[ "$rc" = 2 ] || fail "expected exit code 2, got $rc"
grep "another compaction holds" "$LOGS/5-locked.log" | cut -c1-200

step "6. lock deleted: the next run replays the journal and compacts the rest"
nn hdfs dfs -rm "$TEST_ROOT/.compaction/lock" > /dev/null
job > "$LOGS/6-recovery.log" 2>&1
grep -E "compact_hdfs: (recovering|replayed|run .*fewer)" "$LOGS/6-recovery.log" | cut -c1-200
grep -q "recovering run" "$LOGS/6-recovery.log" || fail "no journal was replayed"
nn hdfs dfs -ls -R "$TEST_ROOT/.compaction" > "$LOGS/6-work-dir.log"
grep -q "^-" "$LOGS/6-work-dir.log" && fail "files left in the work directory"

step "7. compare with the snapshot"
snapshot "$WORK/after"
"$PYTHON" -I tests/compaction/verify.py "$WORK/before/data" "$WORK/after/data" "$WORK/mtimes.txt" "$TEST_ROOT" \
  | tee "$LOGS/7-verify.log"

step "8. late files in two compacted hours"
nn bash -s -- "$TEST_ROOT" <<'EOF'
set -e
for z in raw/cran_mirror_logs clean/cran_mirror_logs; do
  hour=$(hdfs dfs -ls -C -d "$1/$z/dt=*/hr=*" | head -1 | sed "s|^$1/$z/||")
  first=$(hdfs dfs -ls -C "/data/$z/$hour" | grep -v '/\.' | head -1)
  hdfs dfs -cp "$first" "$1/$z/$hour/part-late-0-0"
done
EOF
rm -rf "$WORK/before" "$WORK/after"
snapshot "$WORK/before"
mtimes "$WORK/mtimes.txt"
job > "$LOGS/8-late.log" 2>&1
grep -E "compact_hdfs: run .*fewer" "$LOGS/8-late.log" | cut -c1-200
snapshot "$WORK/after"
"$PYTHON" -I tests/compaction/verify.py "$WORK/before/data" "$WORK/after/data" "$WORK/mtimes.txt" "$TEST_ROOT" \
  | tee "$LOGS/8-verify.log"

step "9. delete the copy"
nn hdfs dfs -rm -r -skipTrash "$(dirname "$TEST_ROOT")" > /dev/null
step "PASSED (logs in $LOGS)"
