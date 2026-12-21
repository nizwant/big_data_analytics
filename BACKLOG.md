# Backlog

What is left to build, test and write, measured against the promises of Milestone 1
(`deliverables/Milestone_1.md`) and Milestone 2 (`deliverables/Milestone_2.tex`). Written 2026-12-13 against the
top of the PR stack (`feat/geo-ip-lookup-module`, PR #15, which contains #12, #13 and #16). The requirements of
Deliverable 3 were not in the repository at that date, so the priorities follow the promises, not a grading sheet:
recheck them once the requirements are known.

**How to use it:** write your name in a task's *Taken by* line when you start, keep *State* current, and delete the
task once it is merged. Anything that changes a Milestone 2 statement also gets a line with its reason in
`deliverables/Milestone_3_notes.md`, which feeds the report. *Lead* is the person marked R for that area in the
Milestone 1 allocation table: a default, not an assignment.

## Built so far

| Area | What runs | Where |
|---|---|---|
| Ingest | Filebeat on the mirror → Kafka (prod since 2026-12-06); GitHub poller fed by the Airflow DAG `github_watchlist` | `deploy/filebeat/`, `poller/`, `src/airflow/dags/github_watchlist.py` |
| Kafka | 3 brokers on stage/prod (RF 3, min ISR 2). Topics `cran_mirror_logs`, `cran_mirror_logs_clean`, `cran_mirror_package_downloads`, `github_repo_updates`, `github_repo_updates_clean`, `github_repo_list` | `docker-compose.yml`, `deploy/kafka_init.sh`, `schemas/*.avsc` |
| Flink | 3 ingest jobs: validation, Avro, raw and clean Parquet to HDFS. Two TaskManagers on stage/prod (profile `ha`), 7 of 14 slots free; dev runs one, 4 of 7 slots free (CRAN jobs at parallelism 1); a job container cancels the old copy of its job when it starts | `src/pyflink/` |
| HDFS | `/data/raw/…`, `/data/clean/…`, partitioned `dt=YYYY-MM-DD/hr=HH` | |
| Spark | `package_daily_downloads`, `geo_daily_downloads` (both run by hand), `heavy_clients_poc` | `src/spark/jobs/` |
| Cassandra | Keyspace `cran_analytics`: `batch_package_daily_downloads`, `batch_location_daily_downloads`, `batch_network_daily_downloads`, `batch_top_packages`, `batch_package_version_daily`, `batch_mirror_daily_requests`, `batch_mirror_hourly`, `batch_data_quality`, `batch_release_lag`. No `rt_*` tables | `deploy/cassandra_init.sh` |
| MLflow | Tracking server and registry; experiment `heavy-clients-poc` | `src/mlflow/` |
| Monitoring | Health endpoint for Uptime Kuma | `src/healthcheck/` |

## Overview

| ID | Task | Lead | Depends on | When |
|---|---|---|---|---|
| [OPS-1](#ops-1-merge-the-pr-stack-into-dev) | Merge the PR stack into `dev` | anyone | – | now |
| [OPS-2](#ops-2-prod-follow-ups-from-the-first-deployment) | Prod follow-ups from the first deployment | whoever runs prod | – | now |
| [SL-1](#sl-1-speed-layer-windowed-flink-jobs-rt_-tables-cassandra-sink) | Speed layer: windowed Flink jobs, `rt_*` tables, Cassandra sink | Jakub | – | next |
| [ML-B](#ml-b-heavy-client--bot-detection-on-real-data) | Heavy-client / bot detection on real data | Aleks | real history | next |
| [ORCH](#orch-airflow-runs-the-spark-jobs) | Airflow runs the Spark jobs | Mateusz | – | next |
| [DASH](#dash-streamlit-dashboard) | Streamlit dashboard | Łukasz | partly SL-1, BL-*, ML-B | start now |
| [BL-A](#bl-a-hourly-load-forecast) | Hourly load forecast | Mateusz | real history, ORCH | later |
| [BL-C](#bl-c-release-to-download-lag) | Release-to-download lag | Mateusz | `cran/*` separation | later |
| [BL-F](#bl-f-package-activity-clustering-optional) | Package activity clustering (optional) | – | BL-C | optional |
| [DOC-3](#doc-3-deliverable-3-report) | Deliverable 3 report | Jakub | everything above | ongoing |
| [TEST-1](#test-1-re-run-the-manual-tests-and-keep-the-output) | Re-run the manual tests and keep the output | Łukasz | – | before DOC-3 |
| [TEST-2](#test-2-e2e-suite-fa-05-and-the-generated-test-document) | e2e suite: FA-05 and the generated test document | Mateusz | – | before DOC-3 |
| [TEST-3](#test-3-failure-cases-not-tested-yet-and-latency) | Failure cases not tested yet, and latency | Łukasz | SL-1 for latency | later |
| [SMALL](#small-items) | Small items | – | – | any time |

---

## Now

### OPS-1 Merge the PR stack into dev

- **Taken by:**
- **State:** four stacked PRs, all mergeable on 2026-12-13 (there is no CI):
  #12 `feature/mlflow` → `dev`, #13 `feature/model` → `feature/mlflow`, #16 `first_deploy` → `feature/model`,
  #15 `feat/geo-ip-lookup-module` → `first_deploy`.
- **How:** merge from the bottom (#12 first). Before merging the next PR, check that it now targets `dev` and still
  contains its base. If a base branch moved, merge the base into the PR branch; the repo uses merge commits, not
  rebases, so nothing needs a force push.
- **Done when:** `dev` contains the head of #15 and the four branches are deleted.

### OPS-2 Prod follow-ups from the first deployment

Open items from the deployment of 2026-12-06 (`conversations/zetrextjg-2026-12-06-claude-code-prod-deployment.md`,
"Open items").

- **Taken by:**
- **Kafka retention and GitHub max age back to 7 days.** They were set to 30 for the first GitHub sweep, which ended
  around 2026-12-07 02:00 UTC. `deploy/prod.env` in the repo still says `KAFKA_RETENTION_DAYS=30` and
  `GITHUB_MAX_AGE_DAYS=30`, so either the revert was not done or it was not committed. Steps:
  `deploy/README.md`, "Backfilling 30 days of GitHub events".
- **Stage poller.** Stop the poller and the GitHub job on stage if they use the same token as prod; they compete
  for its 5,000 requests an hour.
- **File count.** Check the HDFS file count and the NameNode heap (`deploy/README.md`, "First day"). The backfill
  wrote tens of thousands of small files; the compaction job merges them (`deploy/README.md`, "Compacting the small files").
- **Done when:** `deploy/prod.env` matches what runs on prod, and only prod polls with the prod token.

---

## Next

### SL-1 Speed layer: windowed Flink jobs, rt_* tables, Cassandra sink

- **Lead:** Jakub (PyFlink pipelines). **Taken by:**
- **Why:** the speed layer of the Lambda architecture (Milestone 1 §4.1). Milestone 2 tasks **D** (surge
  detection: windowed count vs a rolling baseline, real-time alerts) and the live half of **E** (live top-N
  packages, error rate, request velocity). The real-time view of the dashboard reads these tables.
- **State:** nothing after ingest. The condition the team set ("about a day of real data first") has been met: prod
  has collected since 2026-12-06.
- **Already decided** (Milestone 2 and `deliverables/Milestone_3_notes.md`):
  - one Cassandra table per query; TWCS with a 48 h TTL for the `rt_*` tables;
  - the release tables need 21–30 days, which deviates from Milestone 1's "48 h for all `rt_*` tables" and must be
    justified in the report;
  - Flink 1.20 has no Cassandra SQL connector, so the PyFlink job writes with the Python `cassandra-driver`.
    Upserts are idempotent, so at least once is enough;
  - a 1-minute watermark delay for the windowed jobs;
  - the latency target is 5–10 s;
  - the temporal join (decided 2026-12-21, details in `deliverables/Milestone_3_notes.md`): downloads joined to the
    latest upstream release of the package, on `event_ts`, with the GitHub side's watermark at `fetched_ts - 6 h`
    and no idle timeout on that source. The release columns of `rt_surge_alerts` and the new `rt_release_pulse`
    (7-day horizon) are therefore about 6 h behind; the rest of the `rt_*` tables are not. `cran/*` stays out of all
    `rt_*` tables; `rt_forecast_vs_actual` is dropped. **Known limit for the report: 2.9% of the package-mapped
    releases arrive later than 6 h** (measured on stage, `deliverables/Milestone_3_notes.md`); the speed layer does
    not match them and `batch_release_lag` corrects it. Build it only after the `batch_*` tables are done.
- **State 2026-12-21:** the four jobs (`src/pyflink/rt_*.py`, compose profile `speed`) and the tables are built and
  checked on dev with replayed stage data (`deliverables/Milestone_3_notes.md`). Not on stage or prod; not committed.
  Open: the dashboard page, the health check's job count, latency on live data, a restart test on live data.
- **Inputs:** `cran_mirror_package_downloads` (`package_name`, `package_version`, `artifact_type`, `outcome`),
  `cran_mirror_logs_clean` (every request, with `status`), and `github_repo_updates_clean` (`event_type`,
  `release_tag`, `packages`).
- **Start here:**
  - follow the structure of `src/pyflink/cran_package_downloads.py` and the Kafka settings in
    `src/pyflink/kafka_options.py`;
  - add tables to `deploy/cassandra_init.sh` with `CREATE TABLE IF NOT EXISTS`;
  - new columns on a running stack need `ALTER TABLE … ADD IF NOT EXISTS` (`deploy/README.md`, "Changing a running
    stack").
- **Watch out:**
  - 7 of the 14 slots are free on stage/prod (two TaskManagers, 7 each); a job takes as many as its parallelism.
    Dev runs one TaskManager with the CRAN jobs at parallelism 1, so 4 of its 7 slots are free; for more, start the
    second with `COMPOSE_PROFILES=ha` (and `HEALTH_EXPECT_TASKMANAGERS=2`);
  - an event-time job reading `cran_mirror_logs_clean` needs `table.exec.source.idle-timeout`: the topic has no key,
    and on dev, written by one subtask, it fills one partition at a time for minutes (idle partitions hold the
    watermark back). `cran_mirror_package_downloads` is keyed by package, so its partitions all get data;
  - Python code in Flink runs on managed memory, which prod lowered to `FLINK_TM_MANAGED_FRACTION=0.1` because the
    SQL jobs do not use it, so size it again;
  - raise `HEALTH_EXPECT_FLINK_JOBS` (default 3) for every new job;
  - start a job through `src/pyflink/submit.py` and set `pipeline.name` to its script name, like the ingest jobs: the
    container then cancels the old copy of its job when it is restarted or recreated (`deploy/README.md`, "Flink
    jobs"); add its kind to `deploy/flink_job_id.sh`;
  - for release joins, `cran/*` repositories are not upstream releases (BL-C).
- **Data notes from a parked PoC (2026-12-14, real data on dev):**
  - a `cran/*` repository gets one `PushEvent` to master per CRAN publication, with no tag events, and GitHub's push
    payload no longer lists commits, so the event does not say which version was published (take it from the
    downloads); `cran/*` `ReleaseEvent`s are rare (8 against 222 pushes) but carry the exact CRAN version;
  - only ~37 `cran/*` pushes a day reached dev, fewer than CRAN publishes: check on prod that the feed is complete;
  - upstream: ~6 `ReleaseEvent`s a day on the capped dev watch-list, 93% of tags parse as `[v]X.Y(.Z)(-N)`;
  - the mirror's sample hour has 1,866 downloads over 1,093 packages and at most 9 per package, so per-package
    counts per minute are 0 or 1; count distinct IPs to damp crawlers;
  - GitHub events arrive minutes to hours after `created_at` (GitHub's API latency, tier 2 polled every 5 h): use
    `fetched_ts` as the event-time attribute and keep `event_ts` as a column, or a 1-minute watermark drops them;
  - event-time windows give a result only after the window end plus the 1-minute watermark, so the 5–10 s target
    needs updating aggregates on a time bucket (mini-batch) for the live tables;
  - a resubmitted job starts without state: rebuild it by starting the Kafka sources at a timestamp (now minus the
    longest window), which also keeps the rows' upserts identical.
- **Done when:** the `rt_*` tables fill on stage within the latency target, a restart leaves no duplicate job, and
  the health endpoint counts the new jobs.

### ML-B Heavy-client / bot detection on real data

- **Lead:** Aleks (MLflow and models). **Taken by:**
- **Why:** business case B (Milestone 2: classification of client sessions, to tune a rate limiter on the mirror,
  not to block clients). It also gives the bot share in the mirror health view.
- **State:**
  - the PoC job `src/spark/jobs/heavy_clients_poc.py` exists, with the session, label and feature definitions in
    `src/spark/jobs/heavy_clients.py` and unit tests in `src/spark/tests/`;
  - on the **synthetic** dev history, gradient boosting scores PR-AUC 1.000. That is not credible: the history
    replays one sample hour, so training and validation sessions are near copies;
  - the control runs were never done. Do not report this number.
- **Data:** the job trains on 21 days and validates on 7, so it needs 28 days of real history. Prod reaches that
  around 2027-01-03. To start sooner, upload the mirror's older log files to HDFS and load them with
  `backfill_cran_logs.py --input hdfs://…` (the job behind `dev-spark-backfill-cran-logs`; it replaces only the
  `dt/hr` partitions it writes). The backfill does **not** apply `CRAN_EXCLUDED_IPS`: drop
  `192.168.95.3` (the Uptime Kuma monitor) first, or fix that (SMALL).
- **Run:** `docker compose --profile spark-jobs run --rm spark-heavy-clients-poc`, plus the control runs:
  - `POC_CONTROL=shuffle` (permuted labels, must fail);
  - `POC_CONTROL=planted` (planted label, must pass);
  - `SPLIT=source_session`;
  - several `SEEDS`.

  Results go to the MLflow experiment `heavy-clients-poc`.
- **After the PoC passes:** a training job that registers the model in MLflow; inference in Flink that loads it
  from the registry (the Milestone 2 plan, together with SL-1). Milestone 2 also lists the client's country as a
  feature: `src/spark/jobs/geoip.py` can provide it.
- **Done when:** both controls behave as expected, a verdict on real data is logged in MLflow, and the result is in
  `deliverables/Milestone_3_notes.md`.

### ORCH Airflow runs the Spark jobs

- **Lead:** Mateusz (Airflow DAGs). **Taken by:**
- **Why:** Milestone 1 §4.1 and §5.2 promise that Airflow schedules the daily PySpark jobs and refreshes the
  Cassandra batch views. Milestone 2 lists "production DAGs" as work in progress.
- **State:**
  - DAGs: `github_watchlist` (daily, 04:00), `geoip_refresh` (monthly, the 2nd at 05:00), and
    `stack_connectivity_check` (manual);
  - the DAG `spark_batch` (daily, 02:00, created paused) runs `compact_hdfs`, `package_daily_downloads` and
    `geo_daily_downloads` through the service `spark-runner`;
  - left: unpause it on stage, then prod (`deploy/README.md`, "Compacting the small files"), and see a run succeed.
- **Decided:** Airflow does not run the driver: the Airflow image has another Python than the executors (3.12
  and 3.10), and no Docker socket. `spark-runner`, a container of the Spark image, runs it.
- **Watch out:**
  - `geo_daily_downloads` needs a GeoIP snapshot in HDFS;
  - both batch jobs recompute every day on each run, so a run is idempotent but its cost grows with the history;
  - compaction must not overlap a job that reads the Flink zones: during a partition's swap a reader can count rows
    twice. Run the jobs one after the other in one DAG (compaction first), with `max_active_runs=1`. A killed
    compaction leaves `/data/.compaction/lock`, so a retry fails until someone deletes it (on purpose).
- **Done when:** a daily DAG on stage runs `compact_hdfs`, then `package_daily_downloads` and `geo_daily_downloads`,
  with retries and its logs in HDFS. The forecast and training jobs are added to it later.

### DASH Streamlit dashboard

- **Lead:** Łukasz (Streamlit). **Taken by:** Łukasz
- **Why:** all three user-facing deliverables of Milestone 1. The views are defined in Milestone 2, "Presentation to
  end users":
  - real-time demand (live tables and charts from `rt_*`);
  - version adoption and lag (from `batch_*`);
  - mirror health (errors, bot share, active vs dormant packages, load forecast);
  - one chart can merge the real-time and the historical view.
- **State:** initial version on `feat/streamlit-dashboard` (2026-12-18): service `dashboard` (port 8501) with five
  pages (overview, real-time demand, geography and networks, mirror health, version adoption), reading only
  Cassandra; the overview and geography pages run on the three batch tables, every other element shows which task
  fills its table. Without Cassandra it runs on `example_data/cran_logs_1h.txt` (synthesised parts marked *Demo*).
  The health endpoint checks it (`dashboard`). The tables it expects from SL-1, ML-B, BL-A and BL-C are specified in
  `src/streamlit/REQUIREMENTS.md`. The Phase 2 Spark jobs (`package_aggregates`, `mirror_aggregates`, `data_quality`:
  `batch_top_packages`, `batch_package_version_daily`, `batch_mirror_daily_requests`, `batch_mirror_hourly`,
  `batch_data_quality`) are built on `feat/batch-aggregates` and run daily in the DAG `spark_batch`. Not yet run on stage.
  Public access (2026-12-21): `https://bigcran.mi2.ai/{main,stage}/dashboard` behind a login; written, not yet
  pushed or deployed (`deploy/README.md`, "Public addresses"). The Mirror health page lists raw client IPs of heavy
  clients, which everyone with the shared login can see.
- **Can start now** on the three batch tables: downloads per package and day; per country, region and city (with the
  city's coordinates, so a map works); per network (ASN, e.g. consumer ISP vs cloud). Waiting on other tasks: the
  real-time view (SL-1), adoption (BL-C), bot share (ML-B), the forecast (BL-A).
- **Shape:** a compose service that reads only Cassandra (`cran_analytics`) over the network, with no local state.
  Add a check to `src/healthcheck/`. Show the DB-IP attribution next to the geo views, which the CC BY 4.0 licence
  requires.
- **Done when:** the service runs on stage with the three views, each showing whatever its source tables hold.

---

## Later

### BL-A Hourly load forecast

- **Lead:** Mateusz (PySpark). **Taken by:**
- **Why:** business case A (Milestone 2): downloads (or bytes) in hour t+h for h ≤ 168, trained in batch with a
  daily forecast. The dashboard shows a forecast curve with a confidence band and suggests maintenance windows.
- **State:** nothing.
- **Spec:** Milestone 2, "Features for machine learning":
  - lags of 1–24 and 168 h; rolling mean and std over 24 h and 7 days;
  - hour and weekday (cyclic encoding), a holiday flag, distinct clients, the share of failed requests, recent
    GitHub releases;
  - log of the counts, empty hours filled with 0, a time-based split;
  - gradient boosting against a seasonal baseline.
- **Inputs:** hourly aggregates of `/data/clean/cran_mirror_package_downloads` (the daily batch table is too coarse).
  It needs weeks of history, so do the same real-history backfill as ML-B.
- **Done when:** the model beats the seasonal baseline on a time-based validation, is logged in MLflow, and a new
  `batch_*` forecast table is filled daily (through ORCH).

### BL-C Release-to-download lag

- **Lead:** Mateusz (PySpark). **Taken by:**
- **Why:** Milestone 1 deliverable 2 (version adoption and lag analytics) and business case C. Method: peak detection
  on the hourly series after the release timestamp, plus version migration curves.
- **State:** built on `feat/batch-aggregates`: the Spark job `release_lag` (`src/spark/jobs/release_lag.py`) fills
  `batch_release_lag` and runs daily in the DAG `spark_batch`. Method: a release is a `ReleaseEvent` or tag creation;
  its tag's version number is matched with `package_version` of the downloads (`.` and `-` alike); the lag is the time
  from the release to the hour with the most downloads of that version in the following 14 days, reported once that
  window is observed and the version had 10 downloads. `cran/*` is its own `source`. On dev it measures nothing (the
  synthetic downloads match no release); it still has to be run on real data (stage).
  The inputs:
  - `package_name` and `package_version` in `/data/clean/cran_mirror_package_downloads`;
  - `event_ts`, `release_tag`, `packages` and `repo_name` in `/data/clean/github_repo_updates`.
- **Already decided:** `cran/*` repositories are CRAN's own publication mirror. They are pushed after a version is
  accepted, so they are not upstream releases and must be kept apart (`poller/README.md`; on dev, 11 of 136
  `ReleaseEvent`s were from `cran/*`).
- **Decided in the job:** the source is the `repo_name` prefix, with no change to the clean schema; a tag matches a
  version by the number at its end, with `.` and `-` alike (`v1.2.3` is `1.2.3`, `1.2-3` is `1.2.3`).
- **To decide:** the horizon (14 days) and the minimum downloads (10) once there is real history, and whether a
  version CRAN accepted after the horizon should be measured too.
- **History:** GitHub returns at most 90 days and 300 events per timeline, and only on the poller's first poll. Prod
  kept 30 days from its first sweep.
- **Done when:** a `batch_*` table gives the lag per package and version, and the method is written down for the
  report.

### BL-F Package activity clustering (optional)

- **Why:** Milestone 2 task F: k-means on download and release features, giving active vs dormant packages for the
  mirror health view. It is marked optional there.
- **Depends on:** BL-C (release features).

---

## Documentation and tests

### DOC-3 Deliverable 3 report

- **Lead:** Jakub (documentation). **Taken by:**
- **First:** add the Deliverable 3 requirements to `deliverables/` (like `milestone_2_reqs.md`) and recheck this
  backlog against them.
- **Rules:** Milestones 1 and 2 are submitted and are not edited. Changes since Milestone 2, with their reasons, are
  collected in `deliverables/Milestone_3_notes.md`.
- **Owed to the reader:**
  - the reject and duplicate rates on stage/prod. Milestone 2 promised them "after deployment"; for GitHub there is
    `poller/scripts/check_run.py`;
  - the justification of the longer TTL of the release tables (SL-1);
  - the exclusion of `192.168.95.3` in the data-quality section;
  - the DB-IP attribution (required by CC BY 4.0);
  - the heavy-client result, from real data only (ML-B);
  - the GenAI conversations in `conversations/` (Milestone 1 §6).
- **Done when:** the report, presentation and test PDFs are submitted.

### TEST-1 Re-run the manual tests and keep the output

- **Lead:** Łukasz (testing). **Taken by:**
- **Why:** these tests were run once by hand on 2026-12-06 with throwaway scripts, so there is no evidence to
  submit. The test document must show objective, steps, expected result and actual result
  (`deliverables/milestone_2_reqs.md`).
- **Tests** (setup and expected numbers in `deliverables/Milestone_3_notes.md`, "Tests to add"):
  - Filebeat behaviour;
  - Kafka failover with 3 nodes;
  - GeoIP (DAG, Spark job, stale rows, spot checks);
  - the health endpoint ("Monitoring").
- **Done when:** the scripts are in `tests/` and the logs or screenshots are in `deliverables/test_logs/`.

### TEST-2 e2e suite: FA-05 and the generated test document

- **Lead:** Mateusz (Airflow). **Taken by:**
- **State:**
  - FA-05 (the watch-list built by the DAG and handed to the poller via Kafka) has never been verified end to end;
  - `deliverables/test_generated/*.tex` still describes the old FA-05;
  - the Milestone 2 test document calls `deploy/start_logs.sh`, which is now `deploy/dev_start_logs.sh`.
- **Run:** on a started dev stack, `python tests/e2e/run_e2e.py` (with the venv from `tests/e2e/requirements.txt`),
  then `tests/e2e/make_tex.py`. Each case writes its log to `deliverables/test_logs/<ID>.log`.
- **Done when:** every FA/FP case passes and the generated LaTeX is up to date.

### TEST-3 Failure cases not tested yet, and latency

- **Lead:** Łukasz (benchmarking and stress testing). **Taken by:**
- **Not tested so far:**
  - two Kafka brokers down at once;
  - the real VMs (failover was tested in a throwaway Compose project);
  - Filebeat moving from stage to prod (its offsets live in Filebeat's registry);
  - the default Parquet page size with the larger TaskManager;
  - the health data check on a topic that stops growing (only covered by unit tests);
  - Uptime Kuma itself.
- **Latency:** the speed layer's 5–10 s target (Milestone 1 §4.3) has never been measured; that needs SL-1.
- **Done when:** each case has a logged result (pass or a known limit) for the test document.

### SMALL items

- **Spark backfill ignores the monitor filter.** `backfill_cran_logs.py` does not apply `CRAN_EXCLUDED_IPS`, and
  clean rows written before the filter (stage, dev history) still contain `192.168.95.3`. Apply the filter in the
  backfill, or document it.
- **Duplicate DAG run.** Unpausing `github_watchlist` creates a run for the latest 04:00 slot, and the
  `dags trigger` in `deploy/start_github.sh` queues a second one. It is harmless (cache hit) but redundant, and the
  team has not decided whether to change it.
- **Stop Flink jobs with a savepoint.** A job container cancels the old copy of its job (`src/pyflink/submit.py`), which
  leaves its in-progress Flink files behind (hidden; compaction skips them) and writes up to 60 s of records to the clean
  topics again. A stop with a savepoint (not restored) would commit both; it needs a savepoint directory, its cleanup,
  and a fallback to cancel when the stop hangs.
- **Spread slots over the TaskManagers.** Flink fills the slots of the two TaskManagers in no particular order;
  `taskmanager.load-balance.mode: SLOTS` spreads them, but changing it restarts the JobManager and every job.
- **Compose recreates containers.** Docker Compose 5.5.0 recreates every container on each `docker compose up -d`,
  so rerunning `deploy/up.sh` restarts Kafka and HDFS. Check the version on the VMs (`deploy/README.md`, section 1).
