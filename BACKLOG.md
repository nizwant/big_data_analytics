# Backlog

What is left to build, test and write, measured against the promises of Milestone 1
(`deliverables/Milestone_1.md`) and Milestone 2 (`deliverables/Milestone_2.tex`). Written 2026-12-13 against the
top of the PR stack (`feat/geo-ip-lookup-module`, PR #15, which contains #12, #13 and #16). The requirements of
Deliverable 3 were not in the repository at that date, so the priorities follow the promises, not a grading sheet:
recheck them once the requirements are known. Last brought up to date 2026-12-21, after `feat/batch-aggregates` was
rolled out to stage.

**How to use it:** write your name in a task's *Taken by* line when you start, keep *State* current, and delete the
task once it is merged. Anything that changes a Milestone 2 statement also gets a line with its reason in
`deliverables/Milestone_3_notes.md`, which feeds the report. *Lead* is the person marked R for that area in the
Milestone 1 allocation table: a default, not an assignment.

## Built so far

Stage runs `feat/batch-aggregates`; prod runs `dev` (up to PR #20). The difference is REL-1.

| Area | What runs | Where |
|---|---|---|
| Ingest | Filebeat on the mirror → Kafka (prod since 2026-12-06); GitHub poller fed by the Airflow DAG `github_watchlist` | `deploy/filebeat/`, `poller/`, `src/airflow/dags/github_watchlist.py` |
| Kafka | 3 brokers on stage/prod (RF 3, min ISR 2). Topics `cran_mirror_logs`, `cran_mirror_logs_clean`, `cran_mirror_package_downloads`, `github_repo_updates`, `github_repo_updates_clean`, `github_repo_list` | `docker-compose.yml`, `deploy/kafka_init.sh`, `schemas/*.avsc` |
| Flink | 3 ingest jobs (validation, Avro, raw and clean Parquet to HDFS) and, on stage, 4 speed layer jobs (`rt_*`, profile `speed`), among them a temporal join. Two TaskManagers on stage/prod (profile `ha`), 7 slots each: 3 free on stage, 7 on prod. Dev runs one, which the 3 ingest and 4 speed jobs fill. A job container cancels the old copy of its job when it starts | `src/pyflink/` |
| HDFS | `/data/raw/…`, `/data/clean/…`, partitioned `dt=YYYY-MM-DD/hr=HH` | |
| Spark | Daily: `compact_hdfs`, `package_daily_downloads`, `geo_daily_downloads` (stage, prod), and `package_aggregates`, `mirror_aggregates`, `data_quality`, `release_lag` (stage). By hand: `heavy_clients_poc` | `src/spark/jobs/` |
| Airflow | DAGs `github_watchlist` (daily), `geoip_refresh` (monthly), `spark_batch` (daily 02:00 UTC, runs the Spark jobs through `spark-runner`) and `stack_connectivity_check` (manual) | `src/airflow/dags/` |
| Cassandra | Keyspace `cran_analytics`. Stage: 9 `batch_*` and 5 `rt_*` tables. Prod: the 3 `batch_*_daily_downloads` tables | `deploy/cassandra_init.sh` |
| Dashboard | Streamlit, five pages, reading only Cassandra (stage) | `src/streamlit/` |
| MLflow | Tracking server and registry; experiment `heavy-clients-poc` | `src/mlflow/` |
| Monitoring | Health endpoint for Uptime Kuma | `src/healthcheck/` |

## Overview

| ID | Task | Lead | Depends on | When |
|---|---|---|---|---|
| [REL-1](#rel-1-merge-and-roll-out-to-prod) | Merge and roll out to prod | Jakub | – | now |
| [OPS-2](#ops-2-prod-follow-ups-from-the-first-deployment) | Prod follow-ups from the first deployment | whoever runs prod | – | now |
| [SL-1](#sl-1-speed-layer-latency-and-restart-behaviour) | Speed layer: latency and restart behaviour | Jakub | – | next |
| [ML-B](#ml-b-heavy-client--bot-detection-on-real-data) | Heavy-client / bot detection on real data | Aleks | real history | next |
| [BL-A](#bl-a-hourly-load-forecast) | Hourly load forecast | Mateusz | real history | later |
| [BL-C](#bl-c-release-to-download-lag) | Release-to-download lag: check the results, write it up | Mateusz | real history | later |
| [BL-F](#bl-f-package-activity-clustering-optional) | Package activity clustering (optional) | – | – | optional |
| [DOC-3](#doc-3-deliverable-3-report) | Deliverable 3 report | Jakub | everything above | ongoing |
| [TEST-1](#test-1-re-run-the-manual-tests-and-keep-the-output) | Re-run the manual tests and keep the output | Łukasz | – | before DOC-3 |
| [TEST-2](#test-2-e2e-suite-fa-05-and-the-generated-test-document) | e2e suite: FA-05 and the generated test document | Mateusz | – | before DOC-3 |
| [TEST-3](#test-3-failure-cases-not-tested-yet-and-latency) | Failure cases not tested yet, and latency | Łukasz | – | later |
| [SMALL](#small-items) | Small items | – | – | any time |

---

## Now

### REL-1 Merge and roll out to prod

- **Taken by:**
- **State:** `feat/batch-aggregates` runs on stage (2026-12-21), with all 7 Flink jobs up. It is not merged (its PR
  is stacked on the dashboard's, #19) and not on prod.
- **Public addresses:** live since 2026-12-21 (`bigcran.mi2.ai/{main,stage}/health` and `/dashboard`); `/main` and
  `/stage` are gone, so Uptime Kuma monitors must use the new ones. `/main/dashboard` asks for the login but has
  nothing behind it until prod runs the dashboard.
- **Prod:**
  - `deploy/prod.env` still lacks the speed layer's `HEALTH_EXPECT_FLINK_JOBS=7` (it has the off-heap memory already)
    and `CASSANDRA_MAX_HEAP` (stage: `4G`; with the default 512 MB, three dashboard pages crashed there);
  - choose `LAG_HORIZON_DAYS` and `LAG_MIN_DOWNLOADS`: with data from 2026-12-06, the default 14-day window measures
    little before January (`stage.env` uses 7 and 5);
  - roll out as in `deploy/README.md`, "Speed layer jobs" and "Compacting the small files".
- **Done when:** `dev` contains the branch, prod runs it, and `/main/dashboard` opens behind the login.

### OPS-2 Prod follow-ups from the first deployment

Open items from the deployment of 2026-12-06 (`conversations/zetrextjg-2026-12-06-claude-code-prod-deployment.md`,
"Open items").

- **Taken by:**
- **Kafka retention and GitHub max age back to 7 days.** They were set to 30 for the first GitHub sweep, which ended
  around 2026-12-07 02:00 UTC. `deploy/prod.env` in the repo still says `KAFKA_RETENTION_DAYS=30` and
  `GITHUB_MAX_AGE_DAYS=30`, and prod runs with them: the team chose on 2026-12-20 to keep them for now. To go back:
  `deploy/README.md`, "Backfilling 30 days of GitHub events".
- **Stage poller.** Stop the poller and the GitHub job on stage if they use the same token as prod; they compete
  for its 5,000 requests an hour.
- **Done when:** `deploy/prod.env` matches what runs on prod, and only prod polls with the prod token.

---

## Next

### SL-1 Speed layer: latency and restart behaviour

- **Lead:** Jakub (PyFlink pipelines). **Taken by:**
- **Why:** the speed layer of the Lambda architecture (Milestone 1 §4.1): Milestone 2 tasks **D** (surge detection)
  and the live half of **E** (top packages, error rate, request velocity).
- **State:** the four jobs (`src/pyflink/rt_*.py`, compose profile `speed`) and the `rt_*` tables run on stage since
  2026-12-21 and feed the real-time page. Checked before on dev against replayed stage data
  (`deliverables/Milestone_3_notes.md`).
- **Decided** (reasons in `deliverables/Milestone_3_notes.md`):
  - one Cassandra table per query, TWCS; TTL 48 h, except 30 days for `rt_github_releases` and `rt_release_pulse`,
    which deviates from Milestone 1's "48 h for all `rt_*` tables" and must be justified in the report;
  - the temporal join of downloads with the latest upstream release, on `event_ts`, with the GitHub side's watermark
    at `fetched_ts - 6 h`. **Known limit for the report: 2.9% of the package-mapped releases arrive later than 6 h**
    and are not matched in the speed layer; `batch_release_lag` covers them;
  - `cran/*` stays out of all `rt_*` tables; `rt_forecast_vs_actual` is dropped.
- **Open:**
  - the latency target of 5–10 s has not been measured on live data;
  - restarts: the jobs came back after the TaskManagers were recreated, but the live counts then held records twice
    (SMALL). A JobManager restart and the loss of one TaskManager have not been tried with the speed jobs.
- **Done when:** the latency is measured on stage and is within the target or recorded as a known limit.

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

---

## Later

### BL-A Hourly load forecast

- **Lead:** Mateusz (PySpark). **Taken by:**
- **Why:** business case A (Milestone 2): downloads (or bytes) in hour t+h for h ≤ 168, trained in batch with a
  daily forecast. The dashboard shows a forecast curve with a confidence band and suggests maintenance windows.
- **State:** nothing. The dashboard already has the place for it (`batch_load_forecast`, Mirror health page).
- **Spec:** Milestone 2, "Features for machine learning":
  - lags of 1–24 and 168 h; rolling mean and std over 24 h and 7 days;
  - hour and weekday (cyclic encoding), a holiday flag, distinct clients, the share of failed requests, recent
    GitHub releases;
  - log of the counts, empty hours filled with 0, a time-based split;
  - gradient boosting against a seasonal baseline.
- **Inputs:** `batch_mirror_hourly` (downloads and bytes per hour), or the same hours from
  `/data/clean/cran_mirror_package_downloads`. It needs weeks of history, so do the same real-history backfill as ML-B.
- **Done when:** the model beats the seasonal baseline on a time-based validation, is logged in MLflow, and a new
  `batch_*` forecast table is filled daily (a task in the DAG `spark_batch`).

### BL-C Release-to-download lag

- **Lead:** Mateusz (PySpark). **Taken by:**
- **Why:** Milestone 1 deliverable 2 (version adoption and lag analytics) and business case C. Method: peak detection
  on the hourly series after the release timestamp, plus version migration curves.
- **State:** the Spark job `release_lag` (`src/spark/jobs/release_lag.py`) fills `batch_release_lag`, runs daily in
  the DAG `spark_batch` on stage and feeds the Version adoption page. Method: a release is a `ReleaseEvent` or tag
  creation; its tag's version number is matched with `package_version` of the downloads (`.` and `-` alike); the lag
  is the time from the release to the hour with the most downloads of that version within the horizon, reported once
  the horizon has been observed and the version had enough downloads. The defaults are 14 days and 10 downloads;
  stage uses 7 and 5, because its data starts on 2026-12-06. `cran/*` is its own `source`. The synthetic dev data
  matches no release (use `deploy/seed_dev_from_stage.sh`).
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
- **Done when:** the lags from real data have been looked at, and the method and the chosen horizon are written down
  for the report.

### BL-F Package activity clustering (optional)

- **Why:** Milestone 2 task F: k-means on download and release features, giving active vs dormant packages for the
  mirror health view. It is marked optional there.
- **Depends on:** nothing left (release features: `batch_release_lag`). The table would be `batch_package_activity`.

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
  - the two limits of the speed layer: releases later than 6 h are not matched, and replayed records are counted
    twice;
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
- **Latency:** the speed layer's 5–10 s target (Milestone 1 §4.3) has never been measured; it can be now, on stage
  (SL-1).
- **Done when:** each case has a logged result (pass or a known limit) for the test document.

### SMALL items

- **Live counts include replayed records.** The ingest jobs write to Kafka at least once, so after a restart up to
  60 s of records appear again, and the `rt_*` jobs count them. Seen on stage on 2026-12-21: `rt_mirror_minute` had
  907 requests more than HDFS, all in 4 of 62 minutes, around the TaskManager restarts; unique IPs matched. The batch
  tables are computed from HDFS and are not affected. Document it (done) or deduplicate.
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
