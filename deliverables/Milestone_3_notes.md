# Notes for Deliverable 3

Milestones 1 and 2 are submitted and are not edited. This file lists what the repository did **after**
`Milestone_2.tex` was written and therefore contradicts or extends it, so that the third report can state
the changes with their reasons (the report format asks for "updates to the previous report").
Written 2026-12-06. "Verified" means run on the dev stack on that date; the rest is design or intent.

## Statements in Milestone 2 that are no longer true

| Milestone 2 says | Now | Where |
|---|---|---|
| Kafka: single node, RF 1 (topology table, status table) | Three nodes in the `ha` profile (stage/prod), all broker and KRaft controller; RF 3, `min.insync.replicas=2`. Dev stays at one node. | `docker-compose.yml` (`x-kafka`), `deploy/stage.env`, `deploy/prod.env`, `deploy/kafka_init.sh` |
| Flink: 1 TaskManager, 7 slots (topology table, sizing) | Two TaskManagers in every environment, 7 slots and 3 GB each: 14 slots, of which the three ingest jobs take 7 (3 + 3 + 1). 3 GB more memory per environment. | `docker-compose.yml` (`taskmanager2`) |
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
- **Why a job container cancels and resubmits rather than restoring a savepoint:** the jobs are SQL, whose state Flink
  does not promise to restore once the query changes, and a changed job is the usual reason to recreate a container. The
  jobs already resume from the Kafka offsets committed at their last checkpoint, as after a JobManager restart; what is
  lost is the GitHub job's deduplication state (48 h), so a repeat that reaches it right after a restart is let through.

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
  With the second TaskManager 7 of the 14 slots are free, so such a copy would now run; every start of a job
  container therefore first cancels the copy of its job that is still running (`src/pyflink/submit.py`, jobs named
  after their script).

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
