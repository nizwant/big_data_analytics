# Notes for Deliverable 3

Milestones 1 and 2 are submitted and are not edited. This file lists what the repository did **after**
`Milestone_2.tex` was written and therefore contradicts or extends it, so that the third report can state
the changes with their reasons (the report format asks for "updates to the previous report").
Written 2026-12-06. "Verified" means run on the dev stack on that date; the rest is design or intent.

## Statements in Milestone 2 that are no longer true

| Milestone 2 says | Now | Where |
|---|---|---|
| Kafka: single node, RF 1 (topology table, status table) | Three nodes in the `ha` profile (stage/prod), all broker and KRaft controller; RF 3, `min.insync.replicas=2`. Dev stays at one node. | `docker-compose.yml` (`x-kafka`), `deploy/stage.env`, `deploy/prod.env`, `deploy/kafka_init.sh` |
| Data under `/srv/bigdata/{kafka,hdfs,cassandra,airflow,poller}`, SSD/HDD split only in prose | Two roots: `SSD_DIR=/var/lib/bigdata` (Kafka, Cassandra, NameNode metadata, both Postgres databases) and `HDD_DIR=/srv/bigdata` (DataNode blocks, MLflow artifacts, poller state). The prose in "Disk layout" already described this; the env files did not. | `deploy/*.env`, `deploy/README.md` |
| Filebeat on the mirror: work in progress | Config and install guide written and tested against a real Filebeat 8.19.0 on dev. Not yet run on the real mirror. | `deploy/filebeat/` |
| Spark, MLflow: planned | Both running. Spark job `package_daily_downloads`; MLflow 3.18 tracking server and registry. | `src/spark/`, `src/mlflow/` |
| `deploy/start_logs.sh` in the deployment procedure and in the test setup | Renamed `deploy/dev_start_logs.sh` (dev only). The Spark backfill service is now `dev-spark-backfill-cran-logs`. | `deploy/`, `docker-compose.yml` |
| Flink Kafka clients with default settings | Sinks write with `acks=all`, idempotent producers, 50 ms batching and lz4, at least once; sources have client-id prefixes; every client takes the full broker list. | `src/pyflink/kafka_options.py` |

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
  Python `cassandra-driver` (idempotent upserts, so at-least-once is enough). Not built yet.
- **Real prod data first:** the first Flink jobs (windows, joins), the `rt_*` tables and any clean-schema change wait
  for about a day of real data. A draft design exists (tables per query, TWCS, TTL 48 h; the release tables need
  21-30 days, a deviation from "48 h for all `rt_*` tables" in Milestone 1 that has to be justified in the report).

## Facts worth a table or a paragraph

- **Small files:** Flink finalizes one Parquet file per subtask at every checkpoint, which is 180 files per hour
  per sink (measured: 183 files in one hour partition). About 19,000 files a day on prod (an estimate), so about
  7 million a year. The NameNode metadata on disk was 9 MB for 4,500 files; the extrapolation to a year is an
  estimate. A periodic compaction (Airflow and Spark, one file per hour partition) is planned.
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
  The TaskManager has 7 slots, all taken by the three ingest jobs (3 + 3 + 1), so new jobs need more slots.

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
3. **Existing tests to keep in sync:** `Milestone_2_Tests.tex` calls `deploy/start_logs.sh`, now
   `deploy/dev_start_logs.sh`.

## Monitoring (added 2026-12-06)

- `src/healthcheck/` (service `health`, port 8099) is a read-only HTTP endpoint for Uptime Kuma: infrastructure
  checks (`/health`), data freshness (`/health/data`: does the end offset of each topic still grow within a limit),
  one check (`/health/<name>`), JSON (`/status`). It is not in Milestone 2, which lists no uptime monitoring.
- Verified on dev: all 8 infrastructure checks and 5 topic checks answer OK; stopping MLflow gives 503 `FAIL mlflow`
  and 200 `OK` again after the start; expecting 2 DataNodes where there is 1 gives 200 `WARN` (503 with `?strict=1`).
  21 unit tests (`src/healthcheck/test_health.py`) cover the decision logic with fake services.
- Not tested: a broker or DataNode down on the 3-node setup, the data check on a topic that stops growing (only in the
  unit tests; the real limit is 10-30 minutes), Uptime Kuma itself.
- Limit: it shows that a service answers and that data flows, not that the data is correct (bad-record rates are not
  checked). The check of Flink counts running jobs against `HEALTH_EXPECT_FLINK_JOBS` (3).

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
  grows with the width of the event-time window, not with the data volume; a daily partition or a compaction job would remove
  this limit. Same issue exists for the CRAN log job, but its events are close to arrival time, so only a few partitions are open.
