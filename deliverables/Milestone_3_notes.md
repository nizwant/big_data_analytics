# Notes for Deliverable 3

Milestones 1 and 2 are submitted and are not edited. This file lists what the repository did **after**
`Milestone_2.tex` was written and therefore contradicts or extends it, so that the third report can state
the changes with their reasons (the report format asks for "updates to the previous report").
Written 2026-12-06. "Verified" means run on the dev stack on that date; the rest is design or intent.

## Statements in Milestone 2 that are no longer true

| Milestone 2 says | Now | Where |
|---|---|---|
| Kafka: single node, RF 1 (topology table, status table) | Three nodes in the `ha` profile (stage/prod), all broker and KRaft controller; RF 3, `min.insync.replicas=2`. Dev stays at one node. | `docker-compose.yml` (`x-kafka`), `deploy/stage.env`, `deploy/prod.env`, `deploy/kafka_init.sh` |
| Flink: 1 TaskManager, 7 slots (topology table, sizing) | Two identical TaskManagers on stage and prod (`taskmanager2` in the `ha` profile), 7 slots each: 14 slots, of which the three ingest jobs take 7 (3 + 3 + 1). Each has `FLINK_TM_PROCESS_SIZE`, so one TaskManager more memory: 3 GB on stage, 5 GB on prod (10 GB of TaskManagers on a 64 GB VM). Dev keeps one TaskManager, like one DataNode and one Kafka node, unless `ha` is on, and runs the two CRAN jobs at parallelism 1 (`FLINK_CRAN_PARALLELISM`), so the ingest jobs take 3 of its 7 slots. | `docker-compose.yml` (`taskmanager2`) |
| Data under `/srv/bigdata/{kafka,hdfs,cassandra,airflow,poller}`, SSD/HDD split only in prose | Two roots: `SSD_DIR=/var/lib/bigdata` (Kafka, Cassandra, NameNode metadata, both Postgres databases) and `HDD_DIR=/srv/bigdata` (DataNode blocks, MLflow artifacts, poller state). The prose in "Disk layout" already described this; the env files did not. | `deploy/*.env`, `deploy/README.md` |
| Filebeat on the mirror: work in progress | Config and install guide written and tested against a real Filebeat 8.19.0 on dev. Running on the real mirror since 2026-12-06. | `deploy/filebeat/` |
| Spark, MLflow: planned | Both running. Seven batch jobs (compaction, package views, geo views, package and mirror aggregates, data quality, release lag); MLflow 3.18 tracking server and registry. Model training on real data is still open. | `src/spark/`, `src/mlflow/` |
| Flink windowed aggregations and joins, `rt_*` tables: planned | Four speed layer jobs and five `rt_*` tables, among them a temporal join of downloads with GitHub releases. On stage since 2026-12-21, not yet on prod. Inference in Flink is still planned. | `src/pyflink/rt_*.py`, `deploy/cassandra_init.sh` |
| Airflow: production DAGs planned | DAG `spark_batch` runs the batch jobs daily at 02:00 UTC (stage and prod; the four newest jobs on stage only). | `src/airflow/dags/spark_batch.py`, `src/spark/jobs/job_runner.py` |
| Streamlit dashboard: planned | Five pages reading Cassandra. On stage since 2026-12-21, not yet on prod. | `src/streamlit/` |
| `deploy/start_logs.sh` in the deployment procedure and in the test setup | Renamed `deploy/dev_start_logs.sh` (dev only). The Spark backfill service is now `dev-spark-backfill-cran-logs`. | `deploy/`, `docker-compose.yml` |
| Flink Kafka clients with default settings | Sinks write with `acks=all`, idempotent producers, 50 ms batching and lz4, at least once; sources have client-id prefixes; every client takes the full broker list. | `src/pyflink/kafka_options.py` |
| GeoIP enrichment (country, city): planned | Implemented in the **batch layer** only: the monthly Airflow DAG `geoip_refresh` loads DB-IP Lite (city and ASN, CC BY 4.0) into HDFS `/data/ref/geoip`; the Spark job `geo_daily_downloads` geolocates the distinct client IPs and writes the views `batch_location_daily_downloads` (country, region, city) and `batch_network_daily_downloads` (ASN). Adds region and ASN to the planned country and city. The clean topics, the Avro schemas and the Flink jobs are unchanged. | `src/airflow/dags/geoip_refresh.py`, `src/spark/jobs/geoip.py`, `src/spark/jobs/geo_daily_downloads.py`, `deploy/cassandra_init.sh` |

## Decisions and their reasons (for "justification of changes")

- **Why three Kafka nodes:** a project requirement. They share one VM, so they protect against the loss of a
  container or its disk, not of the VM (same limit as the three DataNodes).
- **Why at least once, not exactly once, on the Flink Kafka sinks:** exactly once commits a Kafka transaction at each
  checkpoint (60 s), so downstream data would be up to a minute late against the 5-10 s latency target of the
  speed layer, and every reader would need `isolation.level=read_committed`.
- **Why the KRaft voters cannot be changed later:** they are fixed when the data directories are formatted, so
  a running single-node cluster cannot become three; `ha` starts from empty directories.
- **Why the `cran/*` GitHub repositories are kept apart from upstream releases:** `github.com/cran` is CRAN's own
  publication mirror, pushed after a version is accepted by CRAN, so its events do not precede the first downloads.
  They are still polled and stored (`repo_name` starting with `cran/`); the clean schema has no source column yet.
  Affects the entity model (Release), the data quality table and business case C (adoption lag). Details in
  `poller/README.md`. Measured on dev: 11 of 136 `ReleaseEvent`s were from `cran/*`.
- **Cassandra from Flink:** Flink 1.20 has no Cassandra SQL connector; decided to write from the PyFlink job with the
  Python `cassandra-driver` (idempotent upserts, so at-least-once is enough). Built: `src/pyflink/rt_sink.py`.
- **Real prod data first:** the first Flink jobs (windows, joins) and the `rt_*` tables waited for about a day of real
  data. The `rt_*` tables use TWCS with a 48 h TTL, except the two release tables with 30 days, a deviation from "48 h
  for all `rt_*` tables" in Milestone 1 that has to be justified in the report: a release is followed for days, and the
  dashboard lists recent ones.
- **Why a job container cancels and resubmits rather than restoring a savepoint:** the jobs are SQL, whose state Flink
  does not promise to restore once the query changes, and a changed job is the usual reason to recreate a container. The
  jobs already resume from the Kafka offsets committed at their last checkpoint, as after a JobManager restart; what is
  lost is the GitHub job's deduplication state (48 h), so a repeat that reaches it right after a restart is let through.
  Cancelling also leaves the Flink files that were in progress (hidden, leading dot; compaction skips them), and the
  records since the last checkpoint (up to 60 s) are written to the clean topics again, as with the manual cancel
  before. A stop with a savepoint (without restoring it) would avoid both; left for later.
- **Why a second TaskManager rather than more slots in one:** the stack simulates a distributed system, and two
  TaskManagers are two workers: when one dies, Flink restarts its jobs on the other, as long as that one has free slots
  (today the ingest jobs fit on one: 7 slots). Each TaskManager also has its own heap, which matters for the Parquet
  buffers of the 30-day GitHub backfill (below). The second one is in the `ha` profile, like the other extra nodes:
  on dev it would cost up to 3 GB of a developer's machine for slots that the ingest jobs do not need (measured on
  2026-12-14 while idle: 0.6 GB). Slots are not spread evenly over the two
  (`taskmanager.load-balance.mode: SLOTS` would do it, but it needs a JobManager restart).
- **Why the CRAN jobs run at parallelism 1 on dev and 3 on stage/prod:** the 7 slots were never sized to CPU cores; they
  are the jobs' parallelism (3 + 3 + 1), and 3 only matches the topics' 3 partitions. One subtask handles far more
  than the mirror's 2-4 requests per second (Milestone 2 estimate). At 1 on dev the ingest jobs take 3 slots, so one
  TaskManager leaves 4 free for new jobs, and each CRAN sink writes a third of the files (one per checkpoint and hour
  instead of three). Stage and prod keep 3, the setting measured there. The cost: dev no longer runs the CRAN jobs
  with several subtasks, so file counts on dev are a third of stage's, and a problem that needs several subtasks
  shows first on stage. Values other than 1 and 3 split the 3 partitions unevenly (2 gives one subtask two of them).
  Also, `cran_mirror_logs_clean` has no key, and with one producer Kafka's sticky partitioner fills one partition at
  a time: on dev (2026-12-14) one partition got nothing for over 4 minutes while another got every record. The
  downloads job does not mind, but an event-time job reading that topic would hold its watermark back on the idle
  partition unless it sets `table.exec.source.idle-timeout`.
- **Why the job containers own their jobs (`src/pyflink/submit.py`) instead of the manual "stop, cancel, up":** with
  free slots a second copy of a job runs instead of waiting, and the manual order is easy to get wrong (cancelling while
  the container runs makes it resubmit the old code, seen on dev). Jobs are named after their script, so a container
  finds the copy it has to cancel.

- **Why GeoIP in Spark, not at Flink ingest:** the ingest job is SQL only (a lookup needs a Python UDF and the
  database on the TaskManager), all 7 slots were taken (before the second TaskManager), and a geo column would be a clean-schema change in both
  Flink jobs and both `.avsc` files, which waits for real data (above). The database changes monthly, and a batch
  view is simply recomputed with the new one; Milestone 2 had already kept the raw IP for this. Only the distinct
  IPs are looked up, and the `.mmdb` files reach the executors from HDFS (`addFile`), not from the image.
- **Why the geo views are truncated on every run:** a newer snapshot can move an address to another city or
  network, which would leave rows under the old keys; the tables are empty for the seconds of the rewrite.

- **Compaction keeps the hourly layout (`dt/hr`, one file per hour):** readers (the Spark jobs, the e2e tests) and the
  partition columns stay as they are. One hour of CRAN data is a few MB, so daily files would be closer to the HDFS block
  size, but they would change the layout every reader relies on. 24 files a day per zone instead of up to 4,300 is
  enough for the NameNode.
- **Compaction merges the files it listed, not "closed" hours:** an hour never closes for good. The CRAN job accepts
  events up to 7 days old and the GitHub job up to `GITHUB_MAX_AGE_DAYS`, both relative to Kafka arrival, and a job
  catching up after downtime writes into even older hours. So a run deletes exactly the files it merged, and a file
  that lands later is merged on the next run. A run never touches Flink's in-progress files (leading dot), so it is
  safe while the Flink jobs write.
- **Raw text is joined end to end, not rewritten:** the raw zone keeps lines byte for byte (Milestone 2), and joining
  the files keeps every byte in the order Flink wrote them. Parquet is rewritten by Spark with the same columns and
  physical types (INT96 timestamps), and a partition is swapped only if the merged file holds the same rows
  (counts per partition and a multiset comparison).
- **Crash safety:** a journal in HDFS lists every partition's moves and sources before the swap, so the next run
  finishes a run that was killed; a lock file keeps two runs from merging the same files. The unit tests kill a run
  at every file-system operation in turn and check that the next run leaves each hour's data exactly once.
- **Limit:** a reader that lists a partition during its swap (one rename and the deletes, milliseconds) can see the
  merged file and its sources together. HDFS has no atomic multi-file operation, so batch jobs must not run during a
  compaction; the DAG `spark_batch` therefore runs them one after the other, compaction first.

### Speed layer: the temporal join and its 6 h delay (decided and built 2026-12-21)

- **The join:** Flink temporal join (`FOR SYSTEM_TIME AS OF`) of package downloads (probe side, `event_ts`) with the
  latest upstream release per package (versioned side: `ReleaseEvent`s of the watch-list, `packages` unnested, version
  time = GitHub's `event_ts`). It feeds the release columns of `rt_surge_alerts` and a new table `rt_release_pulse`
  (downloads per release in the first 7 days, with the downloads of the tagged version apart; TTL like the other
  release tables). `cran/*` repositories are left out of every `rt_*` table (see below); `rt_forecast_vs_actual` is
  dropped.
- **Why the join waits 6 h:** GitHub events reach us late, so the join has to wait until a release can no longer
  arrive behind a download that it should be matched with. The versioned side's watermark is `fetched_ts - 6 h`:
  `fetched_ts` only says "everything older than 6 h has arrived", the join itself runs on `event_ts`. Flink holds the
  downloads in checkpointed state during the wait (about 40,000 rows), so no delayed Kafka topic is needed and a replay
  of the 30-day Kafka retention gives the same rows as the live job. The GitHub source must not get an idle timeout,
  or the join would stop waiting. The `rt_surge_alerts` row is written at detection without a release, and the
  release columns are added about 6 h later; the dashboard shows "release check pending" meanwhile.
- **Known limit, 3% of releases arrive later than 6 h:** measured on stage (events fetched from 2026-12-07,
  `cran/*` excluded): upstream `ReleaseEvent`s are fetched a median 1.0 h after `event_ts` (p90 4.2 h, p99 15 h); for
  the 582 releases that map to a CRAN package 2.9% are later than 6 h, 2.1% later than 12 h and 0.7% later than 24 h
  (the late ones come from single repositories polled every 5 h). Downloads processed before such a release arrives
  are not matched to it in the speed layer; `batch_release_lag` has the full history and corrects it. To cover 99%, the
  delay would have to be 24 h, which makes the release columns of a live alert too old to be useful.
- **Why `cran/*` is not in the speed layer:** `github.com/cran` is a volunteer-driven archive of CRAN publications and
  its events arrive a day late (`PushEvent` median lag 21 h, 86% later than 6 h; 48 h would be needed for 96.5%).
  The batch release lag keeps it as source `cran`.
- **Why commits do not signal an incoming release:** `PushEvent`s are collected (24,878 on non-`cran/*` repositories),
  but the payload has only the branch and the commit hashes, no messages. Among repositories that release at all, a
  push to `main` or `master` in the last 3 days does not raise the chance of a release in the days 3-10 after
  (36.6% with a push, 37.7% without): a push shows an active repository, not an imminent release. Pushes also reach
  us a median 23 h late, and only 325 of 736 releases had a push in the 3 days before that had already been received
  when the release arrived. There are no tag `CreateEvent`s in the feed (6,724 `CreateEvent`s, all branches).
- **The mirror syncs once a day** and may lag CRAN by up to 2 days, so new versions appear on the mirror in daily
  steps. On stage, the first download of a release's tagged version comes a median 47 h after the GitHub release
  (204 of 281 releases within 7 days; 36 within 24 h, 108 within 48 h, 166 within 72 h). This is why the pulse horizon
  is 7 days and its numbers are shown by day or in 6 h buckets, not by hour.

### Speed layer: built and checked on dev with replayed stage data (2026-12-21)

- **How it was checked:** 14 days of stage data (2026-12-07..20) copied into dev (`deploy/seed_dev_from_stage.sh`),
  replayed into `replay_*` Kafka topics hour by hour (`deploy/replay_to_kafka.sh`; 333 of the 336 hours, the last 3 had
  not been compacted and the first version of the producer skipped them), and the four `rt_*` jobs run on it. The
  Cassandra tables were compared with the same numbers computed independently in DuckDB: minute totals, releases, top
  packages of both windows and all 11 surge alerts with their release tags are identical. `rt_release_pulse` is
  identical for all 473 releases that arrived on time; 9 of 486 releases are missing, all of them more than 6 h late
  (98.6% of the attributed downloads are there).
- **Releases must be sorted before the versioned view.** The "latest release per package" deduplication silently drops
  a release that arrives after a newer one of the same package, and GitHub lists the newest first, so two releases of
  one fetch lost the older version and its downloads. An `OVER` window on the event time in front of it sorts them
  (an `ORDER BY` in a view is removed by the optimizer). It also drops releases more than 6 h late altogether.
- **Catching up needs off-heap memory.** Reading a backlog at full speed (a restart, a replay) ran the TaskManager out
  of direct memory with the default `FLINK_TM_OFFHEAP_SIZE=0`, and the jobs restarted in a loop. With 384 MB off-heap
  (process size 3.5 GB) they ran through.
- **Surge thresholds:** at least 20 client IPs in the hour and 3 times the 24 h average: about one alert a day on this
  data. At 10 IPs it was 33 a day, mostly one-off bursts.

### Speed layer: rolled out to stage (2026-12-21)

- **State:** all 7 Flink jobs (3 ingest, 4 speed) run on the two TaskManagers, 3 of 14 slots free, and the health
  check answers OK. The real-time page shows live data; its release pulse held 215 releases shortly after the start.
- **Live counts against HDFS:** `rt_mirror_minute` held 907 requests more than the Parquet files of the ingest job,
  all within 4 of the 62 minutes compared, the ones around the two TaskManager restarts of the rollout. Unique IPs
  matched exactly, and the downloads matched in the other minutes.
- **Why (limit for the report):** the ingest jobs write to Kafka at least once, so records since their last checkpoint
  are written again after a restart, and the `rt_*` jobs count them. The HDFS files stayed exact, so the batch views
  are not affected. This is the speed layer being approximate and the batch layer correcting it, as in a Lambda
  architecture; deduplication in the `rt_*` jobs was not added.
- **Cassandra heap:** with the default 512 MB, the dashboard's reads of whole views (266,000 package-days after two
  weeks) failed on stage and crashed three pages. Stage now has 4 GB (`CASSANDRA_MAX_HEAP`), the freshness line reads
  a few rows instead of `max()` over the table, and the large batch reads are cached for 10 minutes (`7a842a3`).
- Not measured: the latency on live data.

## Facts worth a table or a paragraph

- **Small files:** Flink finalizes one Parquet file per subtask at every checkpoint, which is 180 files per hour
  per sink (measured: 183 files in one hour partition). About 19,000 files a day on prod (an estimate), so about
  7 million a year. The NameNode metadata on disk was 9 MB for 4,500 files; the extrapolation to a year is an
  estimate. Compaction (2026-12-13): the Spark job `compact_hdfs.py` merges each hour partition of the 8 Flink zones
  into one file (decisions below; results under "Tests to add"). Scheduled since 2026-12-20: the Airflow DAG
  `spark_batch` runs it daily through the service `spark-runner`, which runs the Spark driver. On the VMs the first
  runs merged 213,166 files into 1,879 (stage) and 233,799 into 2,416 (prod), with the same totals for past days.
- **Heavy-client PoC (business case B):** a logistic regression and a gradient boosting model against the best
  single-feature rule, on 28 session features, MLflow experiment `heavy-clients-poc`. On the **synthetic** dev
  history the gradient boosting model scores PR-AUC 1.000, which is not credible (the history replays one hour of
  sample logs, so training and validation sessions are near copies). The shuffle and planted-feature controls were
  not run. Do not report this as a result; repeat on real data.
- **Compose behaviour:** Docker Compose 5.5.0 recreates every container on every `docker compose up -d`
  (verified with a three-line compose file). Re-running `deploy/up.sh` would restart Kafka and HDFS. The VMs'
  version has to be checked (`deploy/README.md`, section 1).
- **Flink job containers:** `docker restart` of a job container submits a second copy of the job; the old copy keeps
  running in the cluster (verified), so a restart without cancelling duplicates the processing if slots are free.
  With the second TaskManager (stage/prod) 7 of the 14 slots are free, so such a copy would now run; every start of a job
  container therefore first cancels the copy of its job that is still running (`src/pyflink/submit.py`, jobs named
  after their script). The jobs submitted before that have no name (`insert-into_…`), so the first rollout on a VM
  cancels them by hand once (`deploy/README.md`, "First rollout of the job guard").

- **GeoIP coverage (example_data, DB-IP Lite 2026-12):** all 6,116 public client IPs of the sample hour resolve to
  a country and ASN (IPv6 too). The unknown share (6.5% of requests) is two **private** addresses, one of them
  (`192.168.95.3`) sending 480 of 7,420 requests: the Uptime Kuma monitor, now left out of the clean data by
  `CRAN_EXCLUDED_IPS` (see below). Check on real data.

## Tests to add to the test document of Deliverable 3

Run once by hand on 2026-12-06; the scripts were throwaway and are **not** in the repository, so rerun and save
the output (screenshots or logs) when writing the tests.

1. **Filebeat behaviour (dev Kafka, test lines with a marker IP):** lines present before the first start are not
   shipped (0 of 5); lines appended afterwards arrive byte for byte (5 of 5, compared after sorting, as partitions
   interleave); a restart sends no duplicates; a new file that appears while Filebeat is stopped is read from its
   first line (3 of 3); Flink accepts the lines (they reach `cran_mirror_logs_clean`); `KAFKA_HOSTS` with one and
   with several brokers is parsed.
2. **Kafka failover (3 nodes, throwaway Compose project):** quorum of 3 voters; every topic RF 3 with min ISR 2 and
   leaders spread over the brokers; with broker 1 stopped, writes continue and the ISR shrinks to 2; a Flink job
   container restarted while broker 1 is down comes back `RUNNING` with no exceptions and keeps consuming; Filebeat
   with all three brokers listed delivers 100 of 100 marker lines; after broker 1 returns there are no
   under-replicated partitions and no lost or duplicated lines; the Schema Registry works with the broker list.
   Not tested: two brokers down at once; the real VMs.
3. **GeoIP (2026-12-06, dev stack):**
   - **DAG `geoip_refresh`:** unpaused at creation, it ran by itself for the 2026-12-02 slot. It wrote both files to
     HDFS through WebHDFS: city 125,263,009 bytes and ASN 9,732,632 bytes, with no `.tmp` left. A manual rerun
     logged "exists" and downloaded nothing. Earlier, with files standing in for HDFS, the same code rejected a 404,
     a non-mmdb file and a month with only an interrupted `.tmp`.
   - **Job `spark-geo-daily-downloads` on the cluster:** the executor on `spark-worker1` fetched both `.mmdb` files
     from `hdfs://namenode:8020` (`addFile`). Per-day downloads are equal in all three views: 24,493 on 2026-11-28
     and 335 on 2026-12-06, the same as `batch_package_daily_downloads`.
   - **Stale rows:** a rerun pinned to a copied snapshot (`GEOIP_MONTH=2026-11`) left only that snapshot's rows
     (113 location rows, 99 network rows). A normal run afterwards restored 2026-12 everywhere.
   - **Spot checks:** 1.1.1.1 is Cloudflare AS13335; 8.8.8.8 is Google AS15169 (Mountain View); 83.0.0.1 is
     Orange Polska (Warsaw).
   - **Dev data:** package downloads concentrate on cloud networks. Amazon (Ashburn) and Google lead, and one
     Wowrack IP made 1,391 downloads in a day. This is the case the ASN view is for.
4. **Compaction (2026-12-13, dev stack):** scripted, unlike the tests above: `tests/compaction/run_test.sh` (logs
   in `deliverables/test_logs/compaction/`), on a copy of the dev Flink zones (5,625 files, 19 of them Flink
   in-progress files).
   - Dry run: 5,601 files in 202 hour partitions would become 202 files.
   - A run killed with `kill -9` right after it staged `clean/cran_mirror_logs`: one hour fully swapped, one with
     its merged file and 19 of its sources not yet deleted, 8 untouched; the lock and the journal were left behind.
   - The next run refused to start (exit code 2) while the lock existed. With the lock deleted, it replayed the
     journal, compacted the other zones, and left no work files.
   - An independent comparison with a snapshot taken before (`tests/compaction/verify.py`) found no difference:
     text files are the sources joined byte for byte in modification-time order (67 MB); Parquet holds the same
     rows (175,181), the same schema and the same physical types (INT96 timestamps); in-progress files and
     single-file hours unchanged.
   - Late files: a Flink file copied into two merged hours (text and Parquet) was merged into one file per hour
     by the next run, again without differences.
   - Unit tests (`src/spark/tests/test_compaction.py`, 63): planning, late and mid-run files, the lock, and a run
     killed at every one of its file-system operations in turn, each followed by a run that must leave every hour's
     data exactly once. Not tested: compaction while the Flink jobs write (stopped on dev), and the size of a first
     run on prod.
5. **Flink job restarts and the second TaskManager (2026-12-14, dev stack):** scripted,
   `tests/flink_restart/run_test.sh` (logs in `deliverables/test_logs/flink_restart/`). A monitor polled the
   JobManager every 2 s for the whole run: no job name ever had two live jobs.
   - `docker compose restart flink-cran-logs-job` and `up -d --no-deps --force-recreate
     flink-cran-package-downloads-job`: each new container logged "cancelling the running copy <id>". The old job
     ended CANCELED before the new one was submitted, and exactly one copy was RUNNING.
   - A job without a name (the GitHub job submitted without its `pipeline.name` line, as before the guard):
     `deploy/flink_job_id.sh` found it by its plan. Starting the job container next to it gave **two** copies (the
     negative control). The one-time rollout step (stop the container, `flink_job_id.sh --cancel`, up) left one
     named copy.
   - `taskmanager2` stopped: the JobManager saw 1 TaskManager with 7 slots; all three jobs restarted on `taskmanager`
     (0 slots free) and `/health/flink` gave WARN "1/2 TaskManagers". Started again: 2 TaskManagers, 7 of 14 slots
     free, OK.
   - Data flowed afterwards: in 90 s, `cran_mirror_logs_clean` grew by 362 records and
     `cran_mirror_package_downloads` by 108. The consumer lag was below 150 records per partition, roughly the
     records since the last checkpoint.
   - The documented first rollout was rehearsed by hand on dev (`rollout_rehearsal/rehearsal.log`), starting from
     the job containers of the stack before the guard (three unnamed jobs). Result: 3 named jobs RUNNING, 2
     TaskManagers, 7 of 14 slots free.
   - Unit tests: `src/pyflink/test_submit.py` (9, the JobManager's REST API faked: no copy, a RUNNING or RESTARTING
     copy, other and finished jobs left alone, a copy that never ends) and 4 new cases in
     `src/healthcheck/test_health.py`.
   - Not tested: the rollout on the real VMs, a JobManager restart, and a TaskManager loss with too few free slots
     (the jobs would wait for slots).
6. **Existing tests to keep in sync:** `Milestone_2_Tests.tex` calls `deploy/start_logs.sh`, now
   `deploy/dev_start_logs.sh`.

## Monitoring (added 2026-12-06)

- `src/healthcheck/` (service `health`, port 8099) is a read-only HTTP endpoint for Uptime Kuma: infrastructure
  checks (`/health`), data freshness (`/health/data`: does the end offset of each topic still grow within a limit),
  one check (`/health/<name>`), JSON (`/status`). It is not in Milestone 2, which lists no uptime monitoring.
- Verified on dev: all 8 infrastructure checks and 5 topic checks answer OK; stopping MLflow gives 503 `FAIL mlflow`
  and 200 `OK` again after the start; expecting 2 DataNodes where there is 1 gives 200 `WARN` (503 with `?strict=1`).
  21 unit tests then, 25 since the TaskManager check (`src/healthcheck/test_health.py`), cover the decision logic with fake services.
- Not tested: a broker or DataNode down on the 3-node setup, the data check on a topic that stops growing (only in the
  unit tests; the real limit is 10-30 minutes), Uptime Kuma itself.
- Limit: it shows that a service answers and that data flows, not that the data is correct (bad-record rates are not
  checked). The check of Flink counts running jobs against `HEALTH_EXPECT_FLINK_JOBS` (3 by default, 7 on stage with the
  speed layer) and TaskManagers against
  `HEALTH_EXPECT_TASKMANAGERS` (1 by default, 2 in the stage and prod env files; WARN with fewer, FAIL with none).

## Public access through the cluster ingress (added 2026-12-21)

- **Why:** an addition beyond the planned scope, to make the project more interesting to show: the dashboard can be
  opened from outside the lab network, behind a password.
- The dashboard and the health endpoint of both VMs are published by the nginx ingress of the Akira Kubernetes cluster
  (live since 2026-12-21, after stage ran the new version; prod has no dashboard yet):
  `bigcran.mi2.ai/{main,stage}/health` and `bigcran.mi2.ai/{main,stage}/dashboard` (GitOps repository
  `namespace-cran-mirror`: a Service and Endpoints pointing at the VM address, and an Ingress). Milestone 2 describes
  Streamlit but not how users reach it. The health addresses were `bigcran.mi2.ai/{main,stage}` before.
- **Why the ingress and not a proxy on the VM:** the cluster already has the public host name, a TLS certificate and
  the route used for the health checks; the VMs stay on the internal network. No Calico rule was added: the request
  leaves from the ingress controller, on which the repository's policy dump of 2026-12-20 shows no restriction.
- **Why one login at the ingress (basic auth, one shared user) and not in Streamlit:** no application code, and it
  covers pages, assets and the websocket alike. `http://` is redirected to `https://`. Limits: a shared password, no
  per-user accounts; its hash is in the Git repository unencrypted; the VM's port 8501 has no login inside the lab
  network; the health addresses are open, so anyone can see which services are up.
- **Personal data:** the Mirror health page shows the raw IP addresses of heavy clients. The login limits who sees them;
  masking them would be the next step if access widens. Mention in the data protection or limitations section.
- **Path prefix:** each dashboard serves under its public path (`DASHBOARD_BASE_PATH`, Streamlit `baseUrlPath`), so the
  ingress passes requests unchanged. Two things assumed the root and were changed: the world map URL (`theme.py`) and
  the health service's dashboard check (`HEALTH_DASHBOARD_URL`).
- **Verified on dev (2026-12-21),** in a temporary container with the prefix `stage/dashboard`: page, `_stcore/health`,
  the map file and a websocket upgrade answer under the prefix; with no prefix the root still works. The health check
  answered OK with the prefix `main/dashboard` and at the root; 25 unit tests of `src/healthcheck` pass. **Not tested:**
  the ingress routes, the login and the maps in a browser.
  After the push (2026-12-21): both health routes answer OK, both dashboard routes ask for the login (401 without it), and
  the old health addresses answer 404.

## Real data observations (stage, 2026-12-06)

- Filebeat on the mirror delivers lines in the expected common format; the Flink jobs parse them (no rejected lines in the first ~10 minutes, about 240 raw lines).
- Requests from `192.168.95.3` are the Uptime Kuma health monitor of the mirror (per the team), not clients. They must be filtered out before counting clients or training the heavy-client model; the Flink job `cran_logs_ingest.py` now leaves addresses in `CRAN_EXCLUDED_IPS` (set to this one in the env files) out of the clean topic and clean Parquet files; the raw topic and raw files keep them, and they are not counted as rejects. Verified on dev: of 725 raw lines after a restart 43 were from this address, and none of 1,151 clean rows (an address that was not excluded appeared 16 times, so the check can see addresses in the Avro bytes). Only exact addresses are matched, and the Spark backfill job does not apply the filter. Rows written before the restart (on stage and in dev history) still contain it. Mention in the data quality section.

## 30-day GitHub backfill and Flink memory (2026-12-06)

- GitHub returns at most 90 days and 300 events per timeline, only on the poller's first poll of it (later polls return
  only new events); the poller has no age setting. So the first poll is the only chance to get history, and the Flink
  job's `MAX_AGE_DAYS` decides how much of it is kept (older events go to `github_repo_updates_bad` as `stale_timestamp`).
  On prod it is 30 for the first sweep, then 7 again (`GITHUB_MAX_AGE_DAYS`); the Kafka retention of the data topics follows
  (`KAFKA_RETENTION_DAYS`, applied by `deploy/kafka_init.sh` without a restart).
- Measured on dev with a replay of 26,047 raw events through a copy of the job (separate topics, group and HDFS path):
  7 days: 178 hour-partitions, runs without errors. 30 days: 744 partitions (one open Parquet file each) and the job fails.
  First with `OutOfMemoryError: Java heap space` (Parquet page buffers per open file; fixed with 64 KiB pages,
  `GITHUB_PARQUET_PAGE_SIZE`), then `Direct buffer memory` (HDFS client and Snappy buffers; fixed with 1 GB task off-heap).
  The default TaskManager had only a 435 MB task heap once off-heap was added, because 40% of Flink's memory is "managed"
  and these SQL jobs do not use it; with `managed.fraction` 0.1 and a 5 GB process the heap is 2.2 GB. After that the replay
  consumed all 36,576 messages (lag 0) with 3 completed checkpoints and no failures. Not tested: the default page size with
  the larger TaskManager, and the real first poll (a replay delivers everything at once, so it is a harsher case in one
  checkpoint but the real one arrives over one to two hours).
- Design consequence worth a sentence in the report: the clean Parquet layout partitions by event hour (`dt/hr`), so memory
  grows with the width of the event-time window, not with the data volume; a daily partition would remove this limit. The
  compaction job does not: it merges files after Flink has written them, so Flink still opens one file per event hour. Same issue exists for the CRAN log job, but its events are close to arrival time, so only a few partitions are open.
