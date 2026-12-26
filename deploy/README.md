# Deploying to a stage or prod VM

Everything runs from this repository with Docker Compose; stage and prod differ only in their env
file (`deploy/stage.env`: 10.0.10.111, `deploy/prod.env`: 10.0.10.110). Do stage first. The commands
are for the user `bigdata` on the VM, in the checkout of the repository. In the commands below
`E` holds the two env files; every `docker compose` and `deploy/*.sh` call needs them, also the
read-only ones:

```sh
E="--env-file deploy/prod.env --env-file deploy/prod.secrets.env"     # stage: stage.env, stage.secrets.env
```
For stage:
```sh
E="--env-file deploy/stage.env --env-file deploy/stage.secrets.env"     # stage: stage.env, stage.secrets.env
```

## 1. Once per VM

**Docker.** Run `deploy/vm_setup_docker.sh` (Docker Engine and the Compose plugin from Docker's apt
repository), then log out and in again so the `docker` group applies, and restart Docker so the log
limit in `/etc/docker/daemon.json` is used: `sudo systemctl restart docker`.

**Check Compose before trusting it.** Compose 5.5.0 replaced every container on each `docker compose up -d`,
even with nothing changed, which restarts Kafka and HDFS whenever `up.sh` or `start_github.sh` runs again.
Run the same file twice; the second run must say `Running`, not `Recreated`:

```sh
mkdir /tmp/ct && cd /tmp/ct && printf 'services:\n  a:\n    image: busybox\n    command: ["sleep","infinity"]\n' > docker-compose.yml
docker compose up -d && docker compose up -d; docker compose down; cd ~ && rm -r /tmp/ct
docker compose version        # at least 2.24 is needed by docker-compose.yml
```

If it says `Recreated`, install an older 2.x plugin, hold it (`sudo apt-mark hold docker-compose-plugin`)
and check again; until then re-run nothing with `up` on a running stack without `--no-recreate`.

**Kernel setting for Cassandra:** run `deploy/vm_setup_cassandra.sh` (sets `vm.max_map_count`).

**Firewall.** `deploy/vm_setup_ufw.sh` allows incoming traffic only on `et1` from 10.0.10.0/24. Before
running it, make sure your SSH path to the VM (the bastion) arrives on that interface; otherwise
`ufw enable` cuts your own session. Docker-published ports bypass `ufw`, so what keeps the services
private is `BIND_ADDRESS` in the env file (they listen on the VM's address only).

## 2. Code, disks and secrets

```sh
git clone git@github.com:nizwant/big_data_analytics.git && cd big_data_analytics    # a deploy key on the VM, or HTTPS
git checkout <branch>                                    # the branch you deploy

# SSD (/var/lib is on the system SSD): Kafka, Cassandra, NameNode metadata, Postgres. HDD (/srv/bigdata): DataNode blocks etc.
df -h /var/lib /srv/bigdata                              # check which disk each is on
sudo mkdir -p /var/lib/bigdata/kafka /var/lib/bigdata/kafka2 /var/lib/bigdata/kafka3 /var/lib/bigdata/airflow/postgres /var/lib/bigdata/mlflow/postgres /var/lib/bigdata/cassandra /var/lib/bigdata/hdfs/namenode
sudo mkdir -p /srv/bigdata/hdfs/datanode{1,2,3} /srv/bigdata/mlflow/artifacts /srv/bigdata/poller
sudo chown -R 1000:1000 /var/lib/bigdata/kafka /var/lib/bigdata/kafka2 /var/lib/bigdata/kafka3 /var/lib/bigdata/hdfs /srv/bigdata/hdfs /srv/bigdata/mlflow/artifacts /srv/bigdata/poller
sudo chown -R 999:999 /var/lib/bigdata/cassandra         # the Postgres directories set their owner themselves

# Secrets: before the first start (Postgres takes its password only when it first initializes its directory)
cat > deploy/prod.secrets.env <<EOF
AIRFLOW_ADMIN_PASSWORD=$(openssl rand -hex 16)
AIRFLOW_DB_PASSWORD=$(openssl rand -hex 16)
AIRFLOW_FERNET_KEY=$(python3 -c 'import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())')
MLFLOW_DB_PASSWORD=$(openssl rand -hex 16)
EOF
chmod 600 deploy/prod.secrets.env
```

**Each VM gets its own secrets:** run this block on stage as well, with `stage.secrets.env` as the file name
(`E` must name the same file). Do not copy prod's file: a leaked stage file would then open prod, and nothing
needs the values to match, because each VM's Postgres sets its password from its own file when it first starts.
Use a separate GitHub token on stage if possible: both VMs share the 5,000 requests an hour of one token,
and the poller's tiers are sized against that. Keep a copy of both files outside the VMs (password manager):
the Postgres password cannot be recovered after the first start, and the Fernet key is needed to read
encrypted values in Airflow's database.

**Note for the prod to stage copy (not built yet):** `AIRFLOW_FERNET_KEY` is the one secret where a copy can matter.
Airflow encrypts connections and variables in its metadata database with it, so a restored copy of prod's
Airflow database is unreadable on stage unless stage uses prod's key at that moment. Do not restore that
database. Copy the data (Kafka topics, HDFS, Cassandra) and let stage create its own Airflow state: the
repo defines everything it needs outside the database (the GitHub token as `AIRFLOW_VAR_GITHUB_TOKEN`, the
HDFS connection as `AIRFLOW_CONN_WEBHDFS_DEFAULT`, the DAGs as files), so a fresh Airflow database on stage
loses only run history. Likewise the MLflow database refers to the stored artifacts: copy it together with
`/srv/bigdata/mlflow/artifacts` or not at all.

The GitHub token goes in `poller/.env` (not in git), on each VM:

```sh
# Fine-grained token, public repositories read-only; read when the airflow and poller containers are created
cp poller/.env.example poller/.env && chmod 600 poller/.env && nano poller/.env          # set GITHUB_TOKEN=
```

Kafka runs as three nodes (profile `ha`, set in the env file). A cluster that was ever started with one
node cannot become three: the data directories must be empty on the first start.

## 3. Start the stack

```sh
deploy/up.sh $E        # build, start everything, then create topics (RF 3), Avro schemas, HDFS directories, Cassandra tables
```

The first start takes several minutes (images are built; the Flink jobs restart until the init script has
created the topics). Check:

```sh
docker compose $E ps                                                         # all Up / healthy
docker compose $E exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka:19092 describe --status | grep -E "LeaderId|CurrentVoters"   # 3 voters
docker compose $E exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic cran_mirror_logs   # RF 3, min.insync.replicas=2
deploy/inspect.sh $E                                                         # HDFS (3 DataNodes), Kafka offsets and lag, Flink jobs, Spark, Airflow, MLflow
```

Do **not** run `deploy/dev_start_logs.sh` on stage or prod: it is the fake log generator for dev.

### Uptime Kuma

The `health` service (started with the stack) answers on port 8099 of the VM, on `BIND_ADDRESS` like the other
ports; it needs no login and only reads status pages. Add monitors of type "HTTP(s)" in Uptime Kuma:

| URL | Meaning |
|---|---|
| `http://10.0.10.110:8099/health` | 503 when Kafka, Registry, HDFS, Flink, Spark, Cassandra, Airflow or MLflow is down. A missing broker or DataNode answers 200 `WARN`. |
| `http://10.0.10.110:8099/health?strict=1` | The same, but 503 also on `WARN`: alerts when something is degraded. |
| `http://10.0.10.110:8099/health/data` | 503 when a topic's offset has not grown for 10-30 minutes (see `HEALTH_TOPICS` in `src/healthcheck/health.py`): the data stopped, even though everything is up. |

`/health/<name>` checks one thing (`kafka`, `hdfs`, `topic-cran_mirror_logs`, ...), `/status` gives all details as JSON.
Before `deploy/start_github.sh` the GitHub topics do not grow, so the data check fails; skip them until then with
`HEALTH_SKIP=topic-github_repo_updates,topic-github_repo_updates_clean` in the env file and
`docker compose $E up -d --no-deps health`. The service itself is only a window onto the other services: if
it is down, the monitor sees no answer, which Uptime Kuma also reports.

### Public addresses

The VMs are reachable only inside the lab network. The ingress of the Akira cluster publishes two of their ports
(repository `namespace-cran-mirror`, `kustomization/health.yaml`; a push to its `main` is applied within a minute).

| Public address | VM address | Login |
|---|---|---|
| `http://bigcran.mi2.ai/main/health` | `http://10.0.10.110:8099/health` | no |
| `http://bigcran.mi2.ai/stage/health` | `http://10.0.10.111:8099/health` | no |
| `https://bigcran.mi2.ai/main/dashboard` | `http://10.0.10.110:8501/main/dashboard` | yes |
| `https://bigcran.mi2.ai/stage/dashboard` | `http://10.0.10.111:8501/stage/dashboard` | yes |

What follows `/main/health` is appended to `/health`, so `/main/health/data` and `/main/health?strict=1` work. Uptime
Kuma monitors that use the public addresses must use these; the earlier `/main` and `/stage` are gone.

The dashboard login is basic auth at the ingress (user and password hash in `kustomization/dashboard_auth.yaml` of
that repository; a new password: `openssl passwd -apr1`), and `http://` is redirected to `https://`. On the VM's own
port there is no login.

The dashboard serves under the prefix `DASHBOARD_BASE_PATH` from the env file (`main/dashboard` in `prod.env`,
`stage/dashboard` in `stage.env`; empty on dev, so it is at the root). The health service is told the same prefix, so
recreate both together, or `/health` reports the dashboard as down:

```sh
git pull
docker compose $E build dashboard health
docker compose $E up -d --no-deps dashboard health
```

## 4. GitHub data

### Backfilling 30 days of GitHub events

`deploy/prod.env` has the backfill values set: `KAFKA_RETENTION_DAYS=30` (the data topics keep 30 days),
`GITHUB_MAX_AGE_DAYS=30` (the Flink job accepts events up to 30 days old, instead of 7) and larger TaskManager
memory for it. The poller has no age setting: on its first poll of each timeline GitHub returns up to 90 days and
at most 300 events, once, and the job keeps those from the last 30 days. **Start the poller only after these values
are in place**, because events the job rejects as stale are not sent again (they stay in the raw topic and the raw
HDFS files, but not in the clean data).

When every timeline has had its first poll, set the values back to 7 days:
- the poller log counts `remaining=` down to 0 once (this can take one to two hours: tier 2 is limited to 3,500 paid
  requests an hour), and `deploy/inspect.sh $E` shows the consumer lag of `flink-github-events-ingest` near 0;
- in `deploy/prod.env` set `KAFKA_RETENTION_DAYS=7` and `GITHUB_MAX_AGE_DAYS=7` (keep the memory values);
- `deploy/kafka_init.sh $E` applies the retention at once, without a restart. Kafka then deletes data older than
  7 days from the topics; the raw HDFS files and the clean data stay;
- the job reads `GITHUB_MAX_AGE_DAYS` only when it starts: `docker compose $E --profile github up -d --no-deps
  flink-github-events-job` recreates its container, which cancels the running job and submits it again (see
  "Flink jobs" below; only after the "First rollout of the job guard" there).

Measured on dev (replay of 26,047 raw events through a copy of the job): with 7 days it wrote 178 hour-partitions;
with 30 days, 744. Two things were needed for 30 days: the heap ran out first (Parquet page buffers, solved with
`GITHUB_PARQUET_PAGE_SIZE`), then the off-heap memory (solved by `FLINK_TM_OFFHEAP_SIZE`, with the unused managed
memory handed back to the heap). Changing the TaskManager settings restarts all Flink jobs, so do it before the first start.

```sh
deploy/start_github.sh $E     # unpauses and triggers the watch-list DAG, starts the poller and its Flink job
```

The first watch-list build makes about 2,800 GitHub requests and may need several tries an hour apart (see the
main README); the poller starts polling once a build has been published.

## 5. Mirror logs (Filebeat on the mirror)

On the CRAN mirror, not on the VM: [filebeat/README.md](filebeat/README.md). It needs the three Kafka ports of the
VM reachable from the mirror (`10.0.10.110:9092,9094,9095`), the log in Apache common format with `+0000` times, and
the path of the current access log.

## 6. First day

```sh
deploy/inspect.sh $E                                   # offsets grow; consumer lag near 0; Flink jobs RUNNING; no failed checkpoints
docker compose $E exec namenode hdfs dfs -ls /data/raw/cran_mirror_logs /data/raw/cran_mirror_logs_bad
docker compose $E exec namenode hdfs dfs -count -h /data/raw /data/clean      # file count: about 19,000 new files a day
```

A growing `/data/raw/cran_mirror_logs_bad` (look at `reject_reason` in its Parquet files) means the log format is not what the parser expects.

### Compacting the small files

The Airflow DAG `spark_batch` runs the compaction daily at 02:00 UTC, followed by the batch jobs (package
and location views, package and mirror aggregates, data quality, release lag). It
merges each hour partition that ended at least 2 hours ago into one file; see `README.md` (Spark) for what it
does. Airflow asks the service `spark-runner` to run the jobs. Set it up once per VM (the DAG is created
paused):

```sh
docker compose $E build spark-runner                                          # also after a change to a job
docker compose $E up -d --no-deps spark-runner                                # and after every such build
docker compose $E exec airflow airflow dags unpause spark_batch               # runs once now, then daily
```

Do the first compaction on a VM by hand, before unpausing: it merges everything since the start and can take
hours. By hand, run it only when no other Spark job is running and the DAG is not (a job that reads a
partition during its swap can count rows twice):

```sh
docker compose $E build spark-compact-hdfs                                                      # after a pull
docker compose $E --profile spark-jobs run --rm --no-deps -e COMPACT_DRY_RUN=1 spark-compact-hdfs   # preview
docker compose $E --profile spark-jobs run --rm --no-deps spark-compact-hdfs
docker compose $E exec namenode hdfs dfs -count -h /data/raw /data/clean                        # files before/after
```

The first run on a VM merges everything since the start, so it takes longer than the next ones. The last log
line gives the files merged and the reduction. If a run is killed, the next run refuses to start while
`/data/.compaction/lock` exists. When no compaction is running, delete it
(`docker compose $E exec namenode hdfs dfs -rm /data/.compaction/lock`) and run again: the new run first
finishes the swaps the killed run had journaled.

## Seeding a dev stack with stage data

The dev stack runs on synthetic CRAN logs, so batch and speed-layer jobs cannot be judged on it (for example, none of
the dev downloads match a GitHub release). `deploy/seed_dev_from_stage.sh` copies the last 14 days (`--days`) of the
clean zones and the rejected-record zones from the stage HDFS into the dev HDFS, to the separate root `/replay/stage`.
It only reads from stage (SSH as `bigdata@cran-stage`, `--host` to change it), writes nothing to `/data` on dev, and
keeps a local cache (`~/.cache/bigdata-stage-seed`), so a second run, or one without the VPN, copies from the cache.
Run it on the laptop with the dev stack up:

```sh
deploy/seed_dev_from_stage.sh                       # 14 days up to yesterday; --days, --to, --zones, --refresh
CASSANDRA_KEYSPACE=cran_analytics_replay deploy/cassandra_init.sh    # tables for the copy, next to the real ones
docker compose --profile spark-jobs run --rm --no-deps \
  -e HDFS_ROOT=hdfs://namenode:8020/replay/stage -e CASSANDRA_KEYSPACE=cran_analytics_replay spark-release-lag
```

The Spark jobs then read the copy and write to the keyspace `cran_analytics_replay`; the dashboard shows it with
`CASSANDRA_KEYSPACE=cran_analytics_replay`. Run it after the compaction of stage's last day (past days are compacted
at 02:00 UTC); the first time it downloads about 300 MB. The server prints a login banner on every connection, which
is harmless.

## Speed layer jobs (rt_*)

Four Flink jobs in the compose profile `speed` (`src/pyflink/rt_*.py`), one slot each, fill the `rt_*` tables
(`deploy/cassandra_init.sh`). The TaskManagers need the current `bigdata/pyflink` image (`cassandra-driver`) and
off-heap memory to catch up after a restart: `FLINK_TM_OFFHEAP_SIZE=384m`, with `FLINK_TM_PROCESS_SIZE` raised by the
same amount.

```sh
docker compose --profile speed up -d --no-deps --no-recreate flink-rt-mirror-minute-job \
  flink-rt-top-packages-job flink-rt-surge-job flink-rt-releases-job
```

On a VM, after pulling (done on stage and prod 2026-12-21; `stage.env` and `prod.env` have the memory, the expected
job count, the release-lag settings and a 4 GB Cassandra heap):

```sh
docker compose $E up -d --no-deps cassandra                                    # for the heap; wait until healthy
deploy/cassandra_init.sh $E                                                    # the batch_* and rt_* tables
docker compose $E build flink-cran-logs-job spark-runner dashboard health
docker compose $E up -d --no-deps taskmanager taskmanager2                     # restarts every Flink job
docker compose $E up -d --no-deps spark-runner dashboard health                # not while spark_batch is running
docker compose $E up -d --no-deps --no-recreate flink-rt-mirror-minute-job \
  flink-rt-top-packages-job flink-rt-surge-job flink-rt-releases-job
docker compose $E exec airflow airflow dags trigger spark_batch                # fills the batch_* tables now
```

The run took about 15 minutes on prod. On the day of a first rollout "today so far" on the real-time page is too low:
the minute job reads back only one hour when it starts. It is right from the next day.

After a restart of the ingest jobs the live counts show a spike: up to 60 s of records are written to Kafka again and
counted twice. It leaves the 60-minute chart within the hour; the rows stay in Cassandra until their TTL. The batch
tables are computed from HDFS and are not affected. This is accepted: the clean records have no id, so removing
repeats would also merge two identical requests of the same second.

**The minute counts move while the page is open** (since 2026-12-26). `rt_mirror_minute` writes the current minute again
every 2 s instead of once when it is over, and stores the time of the newest request counted in the new column
`updated_at`. To update a VM that runs the older version, after pulling, in this order (the job cannot start without the
column; the page works with and without it):

```sh
deploy/cassandra_init.sh $E                                          # adds the column, changes nothing else
docker compose $E build flink-rt-mirror-minute-job dashboard
docker compose $E up -d --no-deps flink-rt-mirror-minute-job         # cancels the old copy of the job, then submits
docker compose $E up -d --no-deps dashboard
deploy/flink_job_id.sh <host>:8081 rt_mirror_minute                  # one id
```

Then open the real-time page: "Requests today" grows at every refresh, and "Latest request counted" says a few seconds.
The other jobs keep running. Test on a stack of its own: `tests/speed_layer/run_test.sh`.

On start a job reads the Kafka topics from "now minus what it needs" (1 h for the minute and top tables, 7 days and 6 h
for surges and releases), which rebuilds its state; the upserts make that repeat harmless.

On dev with the replayed stage data (see above):

```sh
deploy/replay_to_kafka.sh --topics-only
KAFKA_TOPIC_PREFIX=replay_ CASSANDRA_KEYSPACE=cran_analytics_replay RT_STARTUP=earliest \
  docker compose --profile speed up -d --no-deps --no-recreate flink-rt-mirror-minute-job \
  flink-rt-top-packages-job flink-rt-surge-job flink-rt-releases-job
deploy/replay_to_kafka.sh          # about 6 minutes; --fresh to replay again, then recreate the four jobs
```

## Changing a running stack

Pull, then touch only what changed (this Compose version recreates everything it is given, so name services):

```sh
git pull
docker compose $E build <service>                      # only if its image or source changed
docker compose $E up -d --no-deps <service>            # recreates just that service
docker compose $E up -d --no-recreate <new-service>    # a new service, nothing else touched
```

### Flink jobs

Every Flink job runs in its own container (`flink-…-job`), which submits the job and stays attached to it. Each job is
named after its script (`cran_logs_ingest`, `cran_package_downloads`, `github_events_ingest`; the Flink UI shows
the name). Stopping, restarting or recreating a container does not stop its job in the cluster, so on every start
the container first cancels the copy of its job that is still running, waits until it has ended, and only then submits
(`src/pyflink/submit.py`). The new copy resumes from the Kafka offsets committed at the old copy's last checkpoint
(up to 60 s of records are processed again: at least once). A change to a Flink job or to a topic's Avro schema is
therefore only:

```sh
docker compose $E build flink-cran-logs-job                  # if the code changed (one image for all Flink services)
docker compose $E up -d --no-deps flink-cran-logs-job        # the new container cancels the old job, then submits
deploy/flink_job_id.sh <host>:8081 cran-logs                 # one id: exactly one live job of this kind
```

The same goes for settings read when a job starts, such as `CRAN_EXCLUDED_IPS` and `GITHUB_MAX_AGE_DAYS`.
Do not cancel a job by hand while its container runs: the container sees its job end and submits it again with its
own (old) code. To stop a job, stop its container first, then cancel the job (`deploy/flink_job_id.sh <host>:8081
<kind> --cancel`, or **Cancel Job** in the Flink UI at `<host>:8081`). The kinds are `cran-logs`, `package-downloads`,
`github`, or a job's name; `<host>` is the VM's address from the env file.

On stage and prod there are two TaskManagers, `taskmanager` and `taskmanager2` (profile `ha`, set in the env file),
7 slots each; the ingest jobs take 7 of the 14. If one dies, Flink restarts its jobs on the other while there are
enough free slots. Dev runs only `taskmanager`, and the CRAN jobs at parallelism 1 (`FLINK_CRAN_PARALLELISM`, 3 on stage/prod), so
4 of its 7 slots are free; a dev machine that needs more room starts the second one with `COMPOSE_PROFILES=ha` (and `HEALTH_EXPECT_TASKMANAGERS=2` for the health check).
Changing their settings (`FLINK_TM_*`, `FLINK_PROPERTIES`) recreates them and restarts every job.

### First rollout of the job guard and the second TaskManager

Jobs submitted before this change have no name (they appear as `insert-into_…`), so the new containers cannot find
them, and recreating the containers would leave two copies of every job. Do this once on each VM, naming the services
(not `deploy/up.sh`, which would recreate the whole stack):

```sh
git pull
docker compose $E build flink-cran-logs-job health                          # before stopping anything
docker compose $E up -d --no-deps taskmanager2                              # profile ha from the env file; 14 slots; nothing restarts
docker compose $E --profile github stop flink-cran-logs-job flink-cran-package-downloads-job flink-github-events-job
for kind in cran-logs package-downloads github; do deploy/flink_job_id.sh <host>:8081 $kind --cancel; done
docker compose $E --profile github up -d --no-deps flink-cran-logs-job flink-cran-package-downloads-job flink-github-events-job
docker compose $E up -d --no-deps health                                    # expects 2 TaskManagers (WARN with 1)
deploy/inspect.sh $E                                                        # 2 TaskManagers, 14 slots, 3 jobs RUNNING with names
```

`deploy/flink_job_id.sh` still recognises the unnamed jobs by their plan. Afterwards the Flink UI must list exactly one
running job per name.

### Cassandra

New Cassandra columns need an `ALTER TABLE … ADD IF NOT EXISTS` in
`deploy/cassandra_init.sh`, then `deploy/cassandra_init.sh $E`.
