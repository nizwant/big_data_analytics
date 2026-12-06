# 2026-12-06 — Multi-node Kafka, Filebeat, health endpoint, first deployment to stage and prod

Conversation with Claude Code. User messages are verbatim; assistant replies are condensed. Messages that only checked on progress, asked for status or asked for this dump are left out; where a status check changed a decision, its result is folded into the entry it belongs to. Secrets, tokens and passwords never appeared in the conversation.

---

**User:** I switched the branch to a new one with a PoC model, lets start the data generation parts and check if the model works as intended? Also print the data we are collecting and what the model inferese on

**Assistant:** Started the dev stack and the log generator and ran the heavy-client PoC (sessions with a 30 min gap, decision point at 3 requests and 5 min, label: at least 10 requests in at least 3 five-minute windows within an hour, 28 features). On the synthetic dev history the gradient boosting model scores PR-AUC 1.000, which is not credible: the history replays one hour of sample logs, so training and validation sessions are near copies. The shuffle and planted-feature controls were not run. Not reported as a result; to be repeated on real data.

---

**User:** Yeah the gather of real data (on prod) is the next step, but first I wanted to make sure that the mlflow works (will I be able to add a column or table to a server with data already there, on prod there are no restarts), also we would like to setup pyflink joins and other cassnadra tables before gathering starting the data gathering on prod

**Assistant:** MLflow 3.18 verified (tracking server, registry, Postgres backend). Schema changes without a restart, as checked: Avro in the Schema Registry is BACKWARD compatible, so a new optional field can be added; Cassandra takes `ALTER TABLE … ADD` online but not a type or primary-key change. A Flink job reads its schema at start, so a changed job needs its container recreated.

The unexplained death of `spark-master` (also namenode, kafka) was Docker Compose 5.5.0 on the laptop: every `up -d` recreates containers, even for a three-line compose file. Use `--no-recreate` or `start` there.

---

**User:** Go and read the deliverable 1 and deliverable 2, then lets design those pyflink jobs and cassandra tables (after that we will think over the setup on prod, filebeat on the cran mirror, proper github poller setup, prod main to stage copy and seansbile dev setup from prod like data)

**Assistant:** Draft design after reading both milestones: one Cassandra table per query, TWCS with TTL 48 h for the `rt_*` tables, longer TTL (21–30 days) for the release tables, which deviates from Milestone 1's "48 h for all `rt_*` tables" and has to be justified in the report. Flink 1.20 has no Cassandra SQL connector.

---

**User:** Yes we should separate the CRAN's own publication mirror bcs it gets pushed ones packages hit cran, so it is not that useful for us. This is why I think we should focus on data generation part on prod first then add stuff to cassandra etc. So Ad 1. Lets setup that as A (for a bit later). Ad 2. We should separate them somehow Ad 3. For now let it be. We will think about that after we get at least a 1 day of real data

**Assistant:** Decisions recorded:
- Real prod data first; the first windows, joins and `rt_*` tables wait for about a day of data.
- Cassandra sink from the PyFlink job with the Python `cassandra-driver` (option A, idempotent upserts, so at-least-once is enough), later.
- `cran/*` repositories (CRAN's publication mirror) are kept apart from upstream releases: still polled and stored, distinguishable by `repo_name`, left out of release-lag analysis. Measured on dev: 11 of 136 `ReleaseEvent`s.

---

**User:** Lets write that fact about cran/* somewhere in the repo. And write that filebeat config and deployment setup

**Assistant:** Added the `cran/*` section to `poller/README.md` and the main README. Wrote `deploy/filebeat/filebeat.yml` and a README: filestream input that skips lines present at the first start (`ignore_inactive: since_first_start`), Kafka output with `version: 2.1.0` (required by Kafka 4.x), `acks=-1`, gzip, unlimited retries, the whole broker list. Tested with a real Filebeat 8.19.0 against the dev Kafka: old lines are not shipped (0 of 5), new lines arrive byte for byte (5 of 5), a restart sends no duplicates, a file created while Filebeat was stopped is read from its first line, and Flink accepts the lines. Bug found and fixed: `hosts: ["${KAFKA_HOSTS}"]` rejects a comma list; it must be unquoted.

---

**User:** Also before we setup the data gathering on prod we should first also configure kafka to mutlinode (as a requirement for the project) and optimise the connection to pyflink in that setup. This should only be in the ha profile (on dev 1 node is fine)

**Assistant:** Three Kafka nodes (broker and KRaft controller each) in the `ha` profile; dev stays at one. Replication factor 3, `min.insync.replicas=2`, all clients take the full broker list. Settings come from the env file (`KAFKA_QUORUM_VOTERS`, `KAFKA_REPLICATION_FACTOR`, `KAFKA_MIN_ISR`, `KAFKA_BOOTSTRAP_SERVERS`). `deploy/kafka_init.sh` reads the replication factor from the broker and waits for that many brokers. The KRaft voters are fixed when the data directories are formatted, so a running single node cannot become three.

PyFlink: `src/pyflink/kafka_options.py` gives the sinks `acks=all`, idempotent producer, lz4, 50 ms batching and client ids, and the sources client-id prefixes. The sinks are at-least-once: exactly-once would commit at each 60 s checkpoint, making downstream data up to a minute late against the 5–10 s target.

---

**User:** We can stop mlflow, airflow and cassandra and test the 3-broker setuo

**Assistant:** Tested in a throwaway Compose project: quorum of 3 voters, every topic RF 3 with leaders spread over the brokers; with broker 1 stopped, writes continue and the ISR shrinks to 2; a Flink job container restarted while broker 1 was down came back `RUNNING` and kept consuming; Filebeat with all three brokers delivered 100 of 100 lines; after broker 1 returned, no under-replicated partitions and no lost or duplicated lines; the Schema Registry works with the broker list. Not tested: two brokers down at once, the real VMs. A single bootstrap address fails with broker 1 down, which is why every client gets the list.

---

**User:** Also I want kafka and postgres on ssd's not hdd. Can we change that compared to the original setup with /srv on HDD

**User:** Almost /var/lib is on SSD, /srv/bigdata is on HDD, the /srv itself is on system SSD. I think cassandra should be moved to SSD, about the namenode I am not sure? How big will that be?

**Assistant:** Two roots in the env files: `SSD_DIR=/var/lib/bigdata` and `HDD_DIR=/srv/bigdata`. Cassandra moved to the SSD. NameNode metadata scales with the number of files, not bytes: 9 MB for about 4,500 files on dev. Flink finalizes a Parquet file per subtask at every 60 s checkpoint (183 files in one hour partition), so prod gets about 19,000 files a day, about 7 million a year (an extrapolation): an `fsimage` of 150–200 MB, 2–4 GB NameNode heap. Recommendation: NameNode on the SSD (small, latency-sensitive), and compact the small files, which also speeds up every Spark read.

---

**User:** Yes, that periodic compaction was something I was planning to add either way so that is a good idea. And lets put that namenode on ssd. Then can you update the docs and give me commands to deploy the current stack to vm (from the repo, I will commit the stuff)

**Assistant:** NameNode on the SSD. SSD: Kafka (three), Cassandra, NameNode, both Postgres databases; HDD: DataNode blocks, MLflow artifacts, poller state. Wrote the runbook `deploy/README.md` (Docker, disks, secrets, start, checks, Filebeat, changing a running stack). Flagged in the user's VM scripts: install the Compose version after checking it does not recreate, restart Docker for the log limit, make sure the SSH path arrives on the interface that `ufw` allows.

---

**User:** Move that line "echo 'vm.max_map_count=1048575' | sudo tee /etc/sysctl.d/99-cassandra.conf && sudo sysctl --system"to a file called vm_setup_cassandra.sh so that we have a log of this happening. Rename deploy/start_logs.sh to deploy/dev_start_logs.sh same with backfill so we dont mistake prod vs dev. Rest is I think fine, ufw is setuped correctly dont worry

**Assistant:** Created `deploy/vm_setup_cassandra.sh`; renamed `deploy/start_logs.sh` to `deploy/dev_start_logs.sh` (header says dev only) and the compose service `spark-backfill-cran-logs` to `dev-spark-backfill-cran-logs`. The file `backfill_cran_logs.py` keeps its name because the same job loads real logs on prod with `--input`. Old commands with the previous service name no longer work.

---

**User:** Dont edit the deliverables 1 and 2, leave a note for future deliverable 3

**Assistant:** Reverted the four edits to `Milestone_2.tex` and `Milestone_2_Tests.tex` and wrote `deliverables/Milestone_3_notes.md`: what contradicts Milestone 2 now, decisions with reasons, facts worth a table, tests to repeat. Later findings are appended there.

---

**User:** Can we setup also a small health check on a one port, so that I can meassure it with uptime kuma

**Assistant:** New service `health` (`src/healthcheck/`, port 8099 on `BIND_ADDRESS`), read-only, no volume, no secrets. `/health`: 200 `OK`/`WARN` or 503 `FAIL` for Kafka (ISR, leaders, broker count), Schema Registry, HDFS (DataNodes, safe mode), Flink (running jobs against the expected count), Spark, Cassandra, Airflow, MLflow (a real query). `/health/data`: the offset of each topic must keep growing within a limit. `/health?strict=1` also fails on `WARN`; `/status` is JSON. Verified on dev: stopping MLflow gave 503 and recovery gave 200; expecting 2 DataNodes where there is 1 gave `WARN`. 21 unit tests. The endpoint has no login, so it must stay on the internal network.

---

**User:** okey create a branch first_deploy and commit the changes, I will try to setup the configuration on prod

**Assistant:** Branch `first_deploy` from `feature/model`, three commits (Spark log4j, health service, first deployment). A staged rename slipped into the first commit; redone locally before anything was pushed.

---

**User:** Should I set KAFKA_BOOTSTRAP_SERVER= in the poller config on prod?

**Assistant:** No. Compose sets `KAFKA_BOOTSTRAP_SERVERS` for the poller from the env file (the three-broker list) and it overrides `poller/.env`; the singular name would be ignored. `poller/.env` only needs `GITHUB_TOKEN`.

---

**User:** For prod.secrets should stage have the exact copy for its own secrets

**User:** Okey, lets leave a note about this copy

**Assistant:** No: each VM generates its own secrets (a leaked stage file must not open prod; each Postgres sets its password from its own file at first start). The one case where a copy matters is `AIRFLOW_FERNET_KEY`: do not restore prod's Airflow database onto stage; copy the data and let stage create its own Airflow state, because the token, the HDFS connection and the DAGs are defined outside the database. Written into `deploy/README.md`.

---

**User:** I started by setting this up on the stage machine to see if it runs, then I will setup main prod and disable stage (for now). This is the current status. Current status look clean:

**User:** Right now I just run ./deploy/start_github.sh and run the test script. Can you port forward to ssh (cran-stage)?

**Assistant:** Stage came up clean (3 voters, RF 3, 3 DataNodes, healthy services). The Compose version on the VM, v5.8.1, does not recreate on a second `up`, so the laptop bug is specific to 5.5.0. Opened SSH forwards to the stage UIs on local ports offset by 20000 (the dev stack uses the usual ones).

---

**User:** Can you check why github poller does not generate events?

**Assistant:** Two causes. (1) The poller waits until the DAG `github_watchlist` has published a watch-list; the build makes thousands of requests. (2) `start_github.sh` had been run without the env files, so the poller and its Flink job got the dev defaults: one broker address instead of the list, and state in a Docker volume instead of `/srv/bigdata/poller`. Fix: always pass the env files, or set `COMPOSE_ENV_FILES` in the shell profile of each VM.

---

**User:** Can you restart stage so that it works correctly with all kafka nodes, I want to make sure it works. I dont care about poller recreation, I want the stage in the correct state. I am working on the filebeat so that will arrive soon

**Assistant:** Stopped the poller, cancelled the old GitHub Flink job, recreated both with the stage env files. All 8 containers with a bootstrap setting now use the three-broker list; the poller state is in `/srv/bigdata/poller`; exactly one job of each kind runs. The poller re-sent events it had seen (empty state), so the stage GitHub topic holds duplicates. The old Docker volume was left unused.

---

**User:** 192.168.95.3 is mostlikely our health monitoring (uptime kuma) for cran mirror (we will filter it out later)

**User:** I think we can filter them out at the Flink level

**Assistant:** Filebeat had been delivering real mirror lines in the expected format with no rejects. The monitor address is about 9% of the mirror's traffic and would look like the heaviest client. `CRAN_EXCLUDED_IPS` (exact addresses, in the env files; dev default the same address, because the dev example data contains it) leaves addresses out of the clean Kafka topic and the clean Parquet files; the raw topic and raw files keep them and they are not counted as rejects. Verified on dev: of 725 raw lines after a restart 43 were from the address and none of 1,151 clean rows (a control address appeared 16 times). Later verified on stage: 19 of 212 raw lines, 0 of 203 clean. Rows written before the restart keep the address; the Spark backfill does not apply the filter.

Operational finding: the job containers have `restart: unless-stopped`, so cancelling a job first makes the old container resubmit the old code at once, and a duplicate job appears. The right order is: stop the container, cancel the job, rebuild if the code changed, `up -d --no-deps`. `deploy/flink_job_id.sh` prints or cancels the running job of one kind by name. Saved to memory and the Milestone 3 notes.

---

**User:** How do I get the task id?, do I need that PATH?

**Assistant:** The id is in the Flink UI URL or printed by the helper; the REST `PATCH` is only what the Cancel Job button sends, so it is not needed.

---

**User:** Okey lets setup prod main

**User:** I will run the commands just check the status

**Assistant:** Read-only look at `cran-main`: Docker 29.10.1 with Compose v5.8.1, `/srv/bigdata` is a separate 1 TB disk, `/var/lib/bigdata` did not exist, the checkout was on the old `dev` branch, no secrets yet, `sudo` needs a password, NTP synced. Gave the user the commands. Advice: stop the stage poller first (a shared token shares 5,000 requests an hour) and point Filebeat at prod last, with `KAFKA_HOSTS=10.0.10.110:9092,10.0.10.110:9094,10.0.10.110:9095`.

---

**User:** Before I setup main I want to change a few things: Kafka retention to 30 days, GitHub pooler 30 days and reject events older than 30 days to get the 30 days worth of data from GitHub and then set those values back to 7 days

**User:** Also do we gather data from the firehose or just the targetted repositories?

**Assistant:** Firehose: no. Only the watch-list timelines (organisations and repositories of R packages); `GLOBAL_TRACK_ENABLED` is off, and the global feed would be at most 300 events per poll anyway.

The poller has no age setting: on its first poll of each timeline GitHub returns up to 90 days and at most 300 events, once, so that poll is the only chance at the history; the Flink job's `MAX_AGE_DAYS` decides what is kept (older events go to the bad directory as stale), so the poller must start only after the values are set.

Implemented: `KAFKA_RETENTION_DAYS` (default 7) applied per topic by `deploy/kafka_init.sh`, live and without a restart; `GITHUB_MAX_AGE_DAYS` passed to the GitHub job; values for prod in `deploy/prod.env`; revert steps in `deploy/README.md`.

A replay of 26,047 raw dev events through a copy of the job (separate topics, group and HDFS path) showed a 30-day window does not fit the default TaskManager. 7 days: 178 hour-partitions, fine. 30 days: 744 open Parquet files, first `OutOfMemoryError: Java heap space` (page buffers; fixed with 64 KiB pages, `GITHUB_PARQUET_PAGE_SIZE`), then `Direct buffer memory` (fixed with 1 GB task off-heap). With 40% of Flink memory reserved as unused managed memory the task heap was only 435 MB; a 5 GB process with managed fraction 0.1 gives 2.2 GB. After that the replay consumed all 36,576 messages with lag 0 and no failed checkpoints. These TaskManager settings restart all Flink jobs, so they were set before the first prod start. Test topics, groups and the registry subject were removed by name; four test directories in dev HDFS were left for the user to delete.

---

**User:** Can you stop the port forward to stage, start port forward to main and check airflow

**Assistant:** Stopped the stage tunnel by its exact PID (a broader pattern also matched shell wrappers) and opened the same local ports to `10.0.10.110`. Prod Airflow 3.4.0 healthy, `github_watchlist` unpaused, token set, and the backfill settings confirmed on prod: retention 30 days, GitHub job `MAX_AGE_DAYS=30`, TaskManager 5,120 MB with a 2.2 GB heap, CRAN exclusion active.

---

**Assistant (later status checks, folded in):** Prod healthy: all eight services OK, three Flink jobs with no failed checkpoints, CRAN logs arriving (Filebeat already pointed at prod), small rejects only (stale GitHub events). The watch-list has 16,374 timelines (16,362 in tier 2, polled every 5 h; `POLLER_WATCHLIST_MAX_OWNERS=0` on both stage and prod). The earlier estimate of about 30 minutes for the first sweep was wrong: at the 3,500 requests an hour budget it takes about 5 hours (from about 21:08 UTC), so the 30-day values stay until about 02:00 UTC. `remaining=` in the poller log counts timelines due now, not the total. The stage poller was still running and may compete for the same token.

---

## Open items

- Set `KAFKA_RETENTION_DAYS` and `GITHUB_MAX_AGE_DAYS` back to 7 on prod after the first sweep (steps in `deploy/README.md`, "Backfilling 30 days of GitHub events").
- Stop the poller and GitHub job on stage if it shares prod's token.
- Compaction of the small Parquet files (tens of thousands during the backfill); NameNode on the SSD.
- Cassandra `rt_*` tables and the PyFlink windows and joins, after about a day of real data; the heavy-client controls on real data.
- The Spark backfill does not apply the monitor filter; clean rows written before the filter keep the monitor address.
- Not yet tested: two brokers down at once, the Filebeat switch from stage to prod (offsets are kept in Filebeat's registry), and the default Parquet page size with the larger TaskManager.
- The 30-day memory sizing was tested on dev with a replay, not with the real first poll. On prod the settings were confirmed to be in effect and the jobs had no failed checkpoints at the time of the last check, but the sweep was still running.
