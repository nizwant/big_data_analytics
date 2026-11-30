#!/usr/bin/env bash
# Prints an overview of the running stack: HDFS contents, Kafka topics and offsets,
# the Flink consumer group lag, the Flink cluster, job and checkpoint state, the Spark
# cluster and its recent applications, Airflow, and the MLflow experiments and registered
# models. Read-only.
# Extra arguments are passed to `docker compose`, e.g.:
#   deploy/inspect.sh --env-file deploy/prod.env
set -uo pipefail

cd "$(dirname "$0")/.."

DC=(docker compose "$@")
KAFKA_BIN=/opt/kafka/bin
BOOTSTRAP=kafka:19092
GROUPS_TO_SHOW=(flink-cran-logs-ingest flink-cran-package-downloads flink-github-events-ingest)

section() { printf '\n=== %s ===\n' "$1"; }
kafka() { "${DC[@]}" exec -T kafka "$KAFKA_BIN/$1" --bootstrap-server "$BOOTSTRAP" "${@:2}" 2>/dev/null; }

section "HDFS: datanodes"
"${DC[@]}" exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep -E "^Live datanodes|^Hostname|^DFS Used:|^Num of Blocks" || echo "(namenode not reachable)"

section "HDFS: directories (finalized files per directory, in-progress hidden)"
for root in /data /airflow/logs /spark; do
  if ! "${DC[@]}" exec -T namenode hdfs dfs -test -d "$root" 2>/dev/null; then
    echo "$root  (missing; run deploy/hdfs_init.sh)"
    continue
  fi
  "${DC[@]}" exec -T namenode hdfs dfs -ls -R "$root" 2>/dev/null | grep -v inprogress | awk -v root="$root" '
    $1 ~ /^d/ { dirs[$NF] = 1; next }
    { d = $NF; sub("/[^/]*$", "", d); files[d]++; bytes[d] += $5 }
    END {
      dirs[root] = 1
      for (d in dirs) {
        if (files[d]) printf "%s  [%d files, %.1f KB]\n", d, files[d], bytes[d] / 1024
        else print d
      }
    }' | sort
done

section "HDFS: size per directory (data size, size with replication)"
for dir in /data/raw /data/clean /data/batch /airflow/logs /spark; do
  "${DC[@]}" exec -T namenode hdfs dfs -du -h "$dir" 2>/dev/null | sed 's/^/  /' | grep . || echo "$dir  (missing or empty)"
done

section "Kafka: topics"
kafka kafka-topics.sh --describe | grep -E "^Topic: [^_]" | awk '{print $2, "partitions=" $6, "replication=" $8}'

section "Kafka: messages per topic (sum of latest offsets; per-partition in brackets)"
for topic in $(kafka kafka-topics.sh --list | grep -v '^_'); do
  kafka kafka-get-offsets.sh --topic "$topic" | awk -F: -v t="$topic" '
    { total += $3; parts = parts (parts ? ", " : "") $2 ":" $3 }
    END { printf "%s  %d  [%s]\n", t, total, parts }'
done

for group in "${GROUPS_TO_SHOW[@]}"; do
  section "Kafka: consumer group $group (lag)"
  out=$(kafka kafka-consumer-groups.sh --describe --group "$group")
  if [[ -z "$out" || "$out" == *GroupIdNotFoundException* ]]; then
    echo "(no committed offsets yet: no data consumed, or the job is not running)"
  else
    echo "$out"
  fi
done

section "Schema registry: subjects (latest version)"
"${DC[@]}" exec -T schema-registry python3 -c '
import json, urllib.request
base = "http://localhost:8081"
for subject in json.load(urllib.request.urlopen(base + "/subjects", timeout=10)):
    latest = json.load(urllib.request.urlopen(base + "/subjects/" + subject + "/versions/latest", timeout=10))
    print("%s  version=%s id=%s" % (subject, latest["version"], latest["id"]))
' 2>/dev/null || echo "(schema registry not reachable)"

section "Flink: cluster and jobs"
"${DC[@]}" exec -T jobmanager python3 -c '
import json, urllib.request
base = "http://localhost:8081"
get = lambda path: json.load(urllib.request.urlopen(base + path, timeout=10))
c = get("/overview")
print("taskmanagers=%s slots=%s free=%s" % (c["taskmanagers"], c["slots-total"], c["slots-available"]))
jobs = get("/jobs/overview")["jobs"]
if not jobs:
    print("(no jobs; the GitHub job starts with deploy/start_github.sh)")
for j in sorted(jobs, key=lambda j: j["name"]):
    t = j["tasks"]
    print("%s  %s  uptime=%ds  tasks running=%d/%d failed=%d" % (
        j["state"], j["name"][:60], j["duration"] // 1000, t["running"], t["total"], t["failed"]))
    try:
        cp = get("/jobs/%s/checkpoints" % j["jid"])
        done = cp["counts"]["completed"]
        print("  checkpoints completed=%d failed=%d" % (done, cp["counts"]["failed"]))
    except Exception:
        pass
    try:
        exc = get("/jobs/%s/exceptions" % j["jid"]).get("exceptionHistory", {}).get("entries", [])
        if exc:
            print("  last exception: " + exc[0]["exceptionName"])
    except Exception:
        pass
' 2>/dev/null || echo "(jobmanager not reachable)"

section "Spark: cluster"
"${DC[@]}" exec -T spark-master python3 -c '
import json, urllib.request
m = json.load(urllib.request.urlopen("http://localhost:8080/json/", timeout=10))
print("%s  workers alive=%d  cores used=%d/%d  memory used=%d/%d MB" % (
    m["status"], m["aliveworkers"], m["coresused"], m["cores"], m["memoryused"], m["memory"]))
for w in sorted(m["workers"], key=lambda w: w["host"]):
    print("  %s  %s  cores %d/%d  memory %d/%d MB" % (
        w["host"], w["state"], w["coresused"], w["cores"], w["memoryused"], w["memory"]))
for a in m["activeapps"]:
    print("running: %s  cores=%d  %s" % (a["name"], a["cores"], a["id"]))
' 2>/dev/null || echo "(spark-master not reachable)"

section "Spark: last applications (history server)"
"${DC[@]}" exec -T spark-history python3 -c '
import json, urllib.request
apps = json.load(urllib.request.urlopen("http://localhost:18080/api/v1/applications?limit=5", timeout=10))
if not apps:
    print("(no applications yet)")
for a in apps:
    at = a["attempts"][-1]
    state = "completed" if at["completed"] else "running"
    print("%s  %s  start=%s  duration=%ds" % (a["name"], state, at["startTime"][:19], at["duration"] // 1000))
' 2>/dev/null || echo "(spark-history not reachable)"

section "Airflow: components"
"${DC[@]}" exec -T airflow curl -s http://localhost:8080/api/v2/monitor/health 2>/dev/null \
  | python3 -c '
import sys, json
for name, info in json.load(sys.stdin).items():
    beat = info.get("latest_scheduler_heartbeat") or info.get("latest_triggerer_heartbeat") \
        or info.get("latest_dag_processor_heartbeat") or ""
    print(name, info.get("status"), beat)
' 2>/dev/null || echo "(airflow api-server not reachable)"

section "Airflow: DAGs and import errors"
"${DC[@]}" exec -T airflow airflow dags list --columns dag_id,is_paused 2>/dev/null \
  || echo "(airflow not reachable)"
"${DC[@]}" exec -T airflow airflow dags list-import-errors 2>/dev/null

section "MLflow: experiments and registered models"
"${DC[@]}" exec -T mlflow python -c '
import json, urllib.request
api = "http://localhost:5000/api/2.0/mlflow"
def call(path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(api + path, data=data, headers={"Content-Type": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=10))
for e in call("/experiments/search?max_results=1000").get("experiments", []):
    runs = call("/runs/search", {"experiment_ids": [e["experiment_id"]], "max_results": 1000}).get("runs", [])
    print("experiment %s  %s  runs=%d" % (e["experiment_id"], e["name"], len(runs)))
models = call("/registered-models/search?max_results=1000").get("registered_models", [])
if not models:
    print("(no registered models yet)")
for m in models:
    versions = ", ".join(v["version"] for v in m.get("latest_versions", []))
    aliases = ", ".join("%s=v%s" % (a["alias"], a["version"]) for a in m.get("aliases", []))
    print("model %s  latest versions: %s  aliases: %s" % (m["name"], versions or "-", aliases or "-"))
' 2>/dev/null || echo "(mlflow not reachable)"
