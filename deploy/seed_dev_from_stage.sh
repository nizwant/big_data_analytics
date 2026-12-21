#!/usr/bin/env bash
# Copies real data from the stage VM's HDFS into the dev stack, to try jobs on more than the synthetic dev data.
# Read-only on stage; on dev it writes only under one HDFS root (default /replay/stage), never to /data, so the dev
# pipeline's own data is untouched. Run the batch jobs on the copy with
#   -e HDFS_ROOT=hdfs://namenode:8020/replay/stage -e CASSANDRA_KEYSPACE=cran_analytics_replay
# (create that keyspace first: CASSANDRA_KEYSPACE=cran_analytics_replay deploy/cassandra_init.sh).
#
# Usage: deploy/seed_dev_from_stage.sh [options]
#   --host USER@HOST     the stage VM, reached over SSH without a prompt (default: bigdata@cran-stage)
#   --days N             copy the last N days (default: 14). Stage keeps about two weeks of real history, and 14 days
#                        is enough for 7-day windows (release lag, release pulse) to have complete releases.
#   --to YYYY-MM-DD      last dt= partition to copy (default: yesterday, UTC; today's is still being written)
#   --from YYYY-MM-DD    first dt= partition to copy (default: --to minus N-1 days; overrides --days)
#   --zones a,b,c        HDFS paths below /data to copy (default: clean/cran_mirror_logs,
#                        clean/cran_mirror_package_downloads, clean/github_repo_updates,
#                        raw/cran_mirror_logs_bad, raw/github_repo_updates_bad)
#   --root PATH          HDFS directory on dev to copy into; must start with /replay/ (default: /replay/stage)
#   --cache DIR          local copy of what was fetched (default: ~/.cache/bigdata-stage-seed). A partition that is
#                        already there is not fetched again, so a second run, or one without stage, is fast.
#   --refresh            fetch partitions again even if they are in the cache
#   --fetch-only         only fill the cache; --push-only: only copy the cache into dev HDFS
#   --stage-namenode C   NameNode container on stage (default: bigdata-namenode-1)
#   -h, --help           this text
#
# Needs: ssh access to stage, GNU tar, and the dev stack running (docker compose, service namenode). Run it from the
# repository, or anywhere: it changes to the repository root. Files on stage are only read; the temporary copy it
# makes inside the stage NameNode container is deleted file by file at the end. Files still being written (leading
# dot) are skipped. Compaction of the partitions on stage should have run (past days are compacted at 02:00 UTC);
# otherwise there are many small files.
set -euo pipefail

cd "$(dirname "$0")/.."

HOST=bigdata@cran-stage
FROM=""
DAYS=14
TO=$(date -u -d yesterday +%F)
ZONES=clean/cran_mirror_logs,clean/cran_mirror_package_downloads,clean/github_repo_updates,raw/cran_mirror_logs_bad,raw/github_repo_updates_bad
ROOT=/replay/stage
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/bigdata-stage-seed"
REFRESH=0
DO_FETCH=1
DO_PUSH=1
STAGE_NN=bigdata-namenode-1

usage() { sed -n '2,/^set -euo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'; }

while [ $# -gt 0 ]; do
  case "$1" in
    --host) HOST=$2; shift 2 ;;
    --days) DAYS=$2; shift 2 ;;
    --from) FROM=$2; shift 2 ;;
    --to) TO=$2; shift 2 ;;
    --zones) ZONES=$2; shift 2 ;;
    --root) ROOT=$2; shift 2 ;;
    --cache) CACHE=$2; shift 2 ;;
    --refresh) REFRESH=1; shift ;;
    --fetch-only) DO_PUSH=0; shift ;;
    --push-only) DO_FETCH=0; shift ;;
    --stage-namenode) STAGE_NN=$2; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 1 ;;
  esac
done

case "$ROOT" in
  /replay/?*) ;;
  *) echo "--root must start with /replay/ so that this script cannot touch /data: $ROOT" >&2; exit 1 ;;
esac
for date in "$TO" ${FROM:+"$FROM"}; do
  [[ "$date" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "Not a date (YYYY-MM-DD): $date" >&2; exit 1; }
done
[[ "$DAYS" =~ ^[1-9][0-9]*$ ]] || { echo "--days must be a positive number: $DAYS" >&2; exit 1; }
[ -n "$FROM" ] || FROM=$(date -u -d "$TO - $((DAYS - 1)) days" +%F)
echo "Copying partitions $FROM .. $TO from $HOST into dev HDFS $ROOT (cache $CACHE)"

IFS=, read -r -a ZONE_LIST <<<"$ZONES"
SSH=(ssh -q -o BatchMode=yes -o ConnectTimeout=10 "$HOST")

# The dt= partitions of a zone on stage that fall in --from..--to, one per line (nothing if the zone is absent).
remote_partitions() {
  "${SSH[@]}" "docker exec $STAGE_NN hdfs dfs -ls /data/$1" 2>/dev/null |
    grep -o 'dt=[0-9-]*$' | sort |
    awk -v from="$FROM" -v to="$TO" '{ d = substr($0, 4); if ((from == "" || d >= from) && d <= to) print }' || true
}

# Writes one partition of a zone to stdout as a tar stream, then deletes the temporary copy it made on stage.
REMOTE_FETCH='
set -eu
zone=$1; part=$2
tmp=$(mktemp -d /tmp/seed.XXXXXX)
cleanup() {
  find "$tmp" -type f | while read -r f; do rm "$f"; done
  find "$tmp" -depth -type d | while read -r d; do rmdir "$d"; done
}
trap cleanup EXIT
hdfs dfs -get "/data/$zone/$part" "$tmp/$part" >&2
cd "$tmp/$part"
find . -type f ! -name ".*" | tar -cf - -T -
'

fetch() {
  mkdir -p "$CACHE"
  for zone in "${ZONE_LIST[@]}"; do
    mapfile -t parts < <(remote_partitions "$zone")
    if [ "${#parts[@]}" -eq 0 ]; then echo "[$zone] nothing to copy (no partitions in range, or no such zone)"; continue; fi
    echo "[$zone] ${#parts[@]} partitions on stage, ${parts[0]} .. ${parts[-1]}"
    for part in "${parts[@]}"; do
      dest="$CACHE/$zone/$part"
      if [ -d "$dest" ] && [ "$REFRESH" -eq 0 ]; then continue; fi
      stage_dir="$CACHE/.incoming/$zone/$part"
      mkdir -p "$stage_dir"
      "${SSH[@]}" "docker exec -i $STAGE_NN bash -s -- $zone $part" <<<"$REMOTE_FETCH" |
        tar -xf - -C "$stage_dir"
      # Only a fetch that went through reaches the cache; one that failed half way leaves files in .incoming, which
      # the next run overwrites. The cache's own directories are therefore always whole partitions.
      mkdir -p "$dest"
      # A partition fetched again replaces the old copy: stage may have compacted it since, under other file names.
      find "$dest" -type f | while read -r f; do rm "$f"; done
      cp -a "$stage_dir/." "$dest/"
      find "$stage_dir" -type f | while read -r f; do rm "$f"; done
      find "$stage_dir" -depth -type d | while read -r d; do rmdir "$d"; done
      echo "  fetched $zone/$part ($(find "$dest" -type f | wc -l) files)"
    done
  done
}

# Copies the cached partitions in range into dev HDFS, one zone at a time. Each partition under --root is replaced
# as a whole (never merged, or compacted and uncompacted files would repeat rows), so a repeat run is harmless.
REMOTE_PUSH='
set -eu
root=$1; zone=$2; shift 2
tmp=$(mktemp -d /tmp/seed.XXXXXX)
cleanup() {
  find "$tmp" -type f | while read -r f; do rm "$f"; done
  find "$tmp" -depth -type d | while read -r d; do rmdir "$d"; done
}
trap cleanup EXIT
tar -xf - -C "$tmp"
hdfs dfs -mkdir -p "$root/$zone"
for part in "$@"; do
  hdfs dfs -rm -r -f "$root/$zone/$part" >/dev/null
  hdfs dfs -put "$tmp/$part" "$root/$zone/"
done
'

push() {
  docker compose exec -T namenode hdfs dfs -ls / >/dev/null 2>&1 ||
    { echo "The dev NameNode does not answer: is the stack running (docker compose --profile dev up -d)?" >&2; exit 1; }
  for zone in "${ZONE_LIST[@]}"; do
    [ -d "$CACHE/$zone" ] || { echo "[$zone] not in the cache, skipped"; continue; }
    mapfile -t parts < <(cd "$CACHE/$zone" && ls -d dt=* 2>/dev/null | grep -E '^dt=[0-9]{4}-[0-9]{2}-[0-9]{2}$' |
      awk -v from="$FROM" -v to="$TO" '{ d = substr($0, 4); if ((from == "" || d >= from) && d <= to) print }')
    if [ "${#parts[@]}" -eq 0 ]; then echo "[$zone] no cached partitions in range"; continue; fi
    echo "[$zone] copying ${#parts[@]} partitions to $ROOT/$zone"
    tar -C "$CACHE/$zone" -cf - "${parts[@]}" |
      docker compose exec -T namenode bash -c "$REMOTE_PUSH" -- "$ROOT" "$zone" "${parts[@]}"
  done
  echo "Contents of $ROOT:"
  docker compose exec -T namenode hdfs dfs -du -h "$ROOT"/clean "$ROOT"/raw 2>/dev/null || true
}

[ "$DO_FETCH" -eq 1 ] && fetch
[ "$DO_PUSH" -eq 1 ] && push
echo "Done. Run Spark jobs on the copy with: -e HDFS_ROOT=hdfs://namenode:8020${ROOT} -e CASSANDRA_KEYSPACE=cran_analytics_replay"
