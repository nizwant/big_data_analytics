# Backlog

What is left for the final milestone (Milestone 4). Milestone 3 is submitted and was well received. The requirements, the
plan of the report and the open test cases are in `deliverables/Milestone_4_notes.md`; this list was checked against them
on 2026-12-26. They name **no deadline**: write it here when it is known.

**How to use it:** write your name in a task's *Taken by* line when you start, keep *State* current, and delete the
task once it is merged. Anything that changes a Milestone 3 statement also gets a line with its reason in
`deliverables/Milestone_4_notes.md`, which feeds the report. *Lead* is the person marked R for that area in the
Milestone 1 allocation table: a default, not an assignment.

## Built so far

Stage and prod both run `dev` (up to PR #23), since 2026-12-21. Public health check on 2026-12-26: both OK, 7/7 Flink jobs.

| Area | What runs | Where |
|---|---|---|
| Ingest | Filebeat on the mirror → Kafka (prod since 2026-12-06); GitHub poller fed by the Airflow DAG `github_watchlist` | `deploy/filebeat/`, `poller/`, `src/airflow/dags/github_watchlist.py` |
| Kafka | 3 brokers on stage/prod (RF 3, min ISR 2). Topics `cran_mirror_logs`, `cran_mirror_logs_clean`, `cran_mirror_package_downloads`, `github_repo_updates`, `github_repo_updates_clean`, `github_repo_list` | `docker-compose.yml`, `deploy/kafka_init.sh`, `schemas/*.avsc` |
| Flink | 3 ingest jobs (validation, Avro, raw and clean Parquet to HDFS) and, on stage and prod, 4 speed layer jobs (`rt_*`, profile `speed`), among them a temporal join. Two TaskManagers on stage/prod (profile `ha`), 7 slots each: 3 free on both. Dev runs one, which the 3 ingest and 4 speed jobs fill. A job container cancels the old copy of its job when it starts | `src/pyflink/` |
| HDFS | `/data/raw/…`, `/data/clean/…`, partitioned `dt=YYYY-MM-DD/hr=HH` | |
| Spark | Daily (stage, prod): `compact_hdfs`, `package_daily_downloads`, `geo_daily_downloads`, `package_aggregates`, `mirror_aggregates`, `data_quality`, `release_lag`. By hand: `heavy_clients_poc` | `src/spark/jobs/` |
| Airflow | DAGs `github_watchlist` (daily), `geoip_refresh` (monthly), `spark_batch` (daily 02:00 UTC, runs the Spark jobs through `spark-runner`) and `stack_connectivity_check` (manual) | `src/airflow/dags/` |
| Cassandra | Keyspace `cran_analytics`. Stage and prod: 10 `batch_*` and 5 `rt_*` tables | `deploy/cassandra_init.sh` |
| Dashboard | Streamlit, five pages, reading only Cassandra (stage, prod) | `src/streamlit/` |
| MLflow | Tracking server and registry; experiment `heavy-clients-poc` | `src/mlflow/` |
| Monitoring | Health endpoint for Uptime Kuma | `src/healthcheck/` |

## Overview

*Required*: named in the Milestone 4 requirements. *Promise*: from Milestones 1 to 3.

| ID | Task | Lead | Depends on | Why |
|---|---|---|---|---|
| **Now** | | | | |
| [ML-B](#ml-b-heavy-client--bot-detection-on-real-data) | Heavy-client / bot detection on real data | Aleks | – (full run about 2027-01-03) | required: classifier metrics |
| [BL-A](#bl-a-hourly-load-forecast) | Hourly load forecast | Mateusz | EDA-1 | required: model variants |
| [EDA-1](#eda-1-explain-the-jump-in-downloads-on-13-december) | Explain the jump in downloads on 13 December | Mateusz | – | required: EDA |
| [EDA-2](#eda-2-histograms-correlations-feature-importance) | Histograms, correlations, feature importance | Mateusz | ML-B for the importance | required: EDA |
| [REPO-1](#repo-1-provision-and-run-from-a-fresh-clone) | Provision and run from a fresh clone | Łukasz | – | required: repository |
| [SL-1](#sl-1-speed-layer-latency-and-restart-behaviour) | Speed layer: latency, restarts, loss of a TaskManager | Jakub | – | promise |
| [OPS-2](#ops-2-prod-follow-ups) | Prod follow-ups | whoever runs prod | – | promise |
| **Before the freeze** | | | | |
| [TEST-4](#test-4-end-to-end-test-of-the-complete-solution) | End-to-end test of the complete solution | Łukasz | – | required: tests |
| [TEST-2](#test-2-e2e-suite-fa-05-and-the-milestone-2-cases) | Re-run the Milestone 2 cases, FA-05 | Mateusz | – | required: tests of all milestones |
| [TEST-1](#test-1-re-run-the-manual-tests-and-keep-the-output) | Re-run the manual tests and keep the output | Łukasz | – | required: tests of all milestones |
| [TEST-3](#test-3-failure-cases-not-tested-yet) | Failure cases not tested yet | Łukasz | – | promise |
| [BL-C](#bl-c-release-to-download-lag) | Release-to-download lag: check the results, fix the horizon | Mateusz | real history | promise |
| **Last** | | | | |
| [DOC-4](#doc-4-report-slides-and-test-document) | Report, slides and test document | Jakub, all | everything above | required |
| **Optional** | | | | |
| [BL-F](#bl-f-package-activity-clustering-optional) | Package activity clustering | – | – | promise, marked optional |
| [SMALL](#small-items) | Final touches and small items | – | – | |

*Freeze*: the day the figures and numbers of the final report are taken (DOC-4). It is not chosen yet.

---

## Now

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
  around 2027-01-03. A first run on prod's real data is possible now with a shorter window, `-e TRAIN_DAYS=14 -e VAL_DAYS=5`
  (19 full days, 7 to 25 December): it shows early whether the job, the labels and the controls work. For more history,
  upload the mirror's older log files to HDFS and load them with
  `backfill_cran_logs.py --input hdfs://…` (the job behind `dev-spark-backfill-cran-logs`; it replaces only the
  `dt/hr` partitions it writes). The backfill does **not** apply `CRAN_EXCLUDED_IPS`: drop
  `192.168.95.3` (the Uptime Kuma monitor) first, or fix that (SMALL).
- **Run:** `docker compose --profile spark-jobs run --rm spark-heavy-clients-poc`, plus the control runs (each setting as
  `-e NAME=value` before the service name; on a VM also the `--env-file`s):
  - `POC_CONTROL=shuffle` (permuted labels, must fail);
  - `POC_CONTROL=planted` (planted label, must pass);
  - `SPLIT=source_session`;
  - several `SEEDS`.

  Results go to the MLflow experiment `heavy-clients-poc`.
- **Also needed for the report:** the job logs PR-AUC, ROC-AUC and recall at precision 0.8 per model, but no feature
  importance (EDA-2).
- **After the PoC passes:** a training job that registers the model in MLflow; inference in Flink that loads it
  from the registry (the Milestone 2 plan). Milestone 2 also lists the client's country as a feature:
  `src/spark/jobs/geoip.py` can provide it. Decide with the deadline in view: without live scoring, the report keeps it as
  future work.
- **Done when:** both controls behave as expected, a verdict on real data (pass or fail) is logged in MLflow, the cases ML-01
  to ML-05 have a result, and it is in `deliverables/Milestone_4_notes.md`.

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
  `/data/clean/cran_mirror_package_downloads`. It needs weeks of history, so do the same real-history backfill as ML-B. The
  jump on 13 December (EDA-1) splits the training data in two regimes.
- **Smallest useful version, if time is short:** the comparison with the baseline (MAE, MAPE, test ML-06), logged in MLflow,
  without the daily table.
- **Done when:** the model was compared with the seasonal baseline on a time-based validation (also a loss is a result), is
  logged in MLflow, and a new `batch_*` forecast table is filled daily (a task in the DAG `spark_batch`).

### OPS-2 Prod follow-ups

- **Taken by:**
- **Kafka retention and GitHub max age back to 7 days.** They were set to 30 for the first GitHub sweep, which ended
  around 2026-12-07 02:00 UTC. `deploy/prod.env` in the repo still says `KAFKA_RETENTION_DAYS=30` and
  `GITHUB_MAX_AGE_DAYS=30`, and prod runs with them: the team chose on 2026-12-20 to keep them for now. To go back:
  `deploy/README.md`, "Backfilling 30 days of GitHub events".
- **Stage poller.** Stop the poller and the GitHub job on stage if they use the same token as prod; they compete
  for its 5,000 requests an hour. The stage poller was still running on 2026-12-26 (`/stage/health/data`).
- **Prod dashboard behind the login.** Open `https://bigcran.mi2.ai/main/dashboard` with the login and click through the
  five pages. It answers 401 without the login and the health check of the dashboard is OK; the pages were only checked
  through an SSH tunnel. The slides show this address.
- **Uptime Kuma** must use the new addresses `bigcran.mi2.ai/{main,stage}/health`; `/main` and `/stage` are gone.
- **Done when:** the retention is back at 7 days (or 30 is written down as the choice), only prod polls with the prod
  token, and the prod dashboard was seen behind the login.

### SL-1 Speed layer: latency and restart behaviour

- **Lead:** Jakub (PyFlink pipelines). **Taken by:**
- **Why:** the speed layer of the Lambda architecture (Milestone 1 §4.1): Milestone 2 tasks **D** (surge detection)
  and the live half of **E** (top packages, error rate, request velocity).
- **State:** the four jobs (`src/pyflink/rt_*.py`, compose profile `speed`) and the `rt_*` tables run on stage and
  prod since 2026-12-21 and feed the real-time page. Checked before on dev against replayed stage data
  (`deliverables/Milestone_3_notes.md`).
- **Decided and reported in Milestone 3** (reasons in `deliverables/Milestone_3_notes.md`):
  - one Cassandra table per query, TWCS; TTL 48 h, except 30 days for `rt_github_releases` and `rt_release_pulse`,
    which deviates from Milestone 1's "48 h for all `rt_*` tables";
  - the temporal join of downloads with the latest upstream release, on `event_ts`, with the GitHub side's watermark
    at `fetched_ts - 6 h`. **Known limit for the report: 2.9% of the package-mapped releases arrive later than 6 h**
    and are not matched in the speed layer; `batch_release_lag` covers them;
  - `cran/*` stays out of all `rt_*` tables; `rt_forecast_vs_actual` is dropped.
- **Open:**
  - **Latency:** the target of 5–10 s (Milestone 1 §4.3) has not been measured on live data. Test AM-10 in
    `deliverables/Milestone_4_notes.md` says how.
  - **Loss of a TaskManager:** the 7 jobs use 11 of the 14 slots (3 + 3 + 1 for the ingest jobs, one per speed job), but
    one TaskManager has 7. So if one dies, not every job fits on the other, although the Milestone 3 report says its jobs
    restart there; that was tested with the 3 ingest jobs only. Test it (UP-13), then choose: accept and document it, raise
    `taskmanager.numberOfTaskSlots` (check the memory per slot), or run the CRAN jobs at a lower parallelism.
  - **JobManager restart** with the speed jobs has not been tried (UP-12).
  - After the TaskManagers were recreated on stage, the live counts held records twice. This is accepted and documented,
    not removed: the records have no id, so removing repeats would also merge identical requests of the same second.
- **Done when:** the latency is measured on stage and is within the target or recorded as a known limit, and the behaviour
  after losing a TaskManager is known and written down.

### EDA-1 Explain the jump in downloads on 13 December

- **Lead:** Mateusz (PySpark). **Taken by:**
- **Why:** on 13 December the volume rose from about 15,000 to 120,000–160,000 downloads a day, with 404s rising in step.
  The Milestone 3 report shows it and says it is not explained. It is the most visible feature of the data, it affects the
  averages in the EDA, and the forecast (BL-A) and the heavy-client model (ML-B) train across it.
- **Where to look:** compare the days before and after in `batch_network_daily_downloads`, `batch_location_daily_downloads`
  and `batch_mirror_daily_requests`; then the clients behind the new volume in `/data/clean/cran_mirror_logs`. Check first
  that it is traffic and not our pipeline (Filebeat, the rollout, a replay): the same jump must be in the mirror's own
  log files.
- **Done when:** the cause, or what was ruled out, is in `deliverables/Milestone_4_notes.md`.

### EDA-2 Histograms, correlations, feature importance

- **Lead:** Mateusz (PySpark). **Taken by:**
- **Why:** the final report must show plots, histograms, feature importance and correlations. Milestone 3 had dashboard
  screenshots; the only histogram is the one of the release lag, and correlations and importance do not exist.
- **To build,** as a script in the repository, so the figures can be redone on the freeze date:
  - histograms: downloads per package, requests per client IP, session length and size (log scale);
  - load by hour and weekday;
  - correlations of the 28 session features (case B) and of the hourly series (downloads, clients, failed share, releases);
  - feature importance: coefficients of the logistic regression and permutation importance of the gradient boosting, on the
    validation days (scikit-learn gives no importance for `HistGradientBoostingClassifier` by itself).
- **Data:** clean Parquet of stage or prod. `deploy/seed_dev_from_stage.sh` copies some days to dev.
- **Done when:** the script is in the repository and the figures are in `deliverables/figures/`.

### REPO-1 Provision and run from a fresh clone

- **Lead:** Łukasz (Docker Compose). **Taken by:**
- **Why:** the final repository must hold all scripts and instructions to provision the infrastructure and run the project.
- **To check and fix:**
  - follow `README.md` on a machine that never ran the project, from the clone to a dashboard with data. Its three dev steps
    start the ingest and GitHub only: the batch DAG and the speed layer (profile `speed`) are described elsewhere;
  - follow `deploy/README.md` for a VM; `deploy/vm_setup_*.sh` prepare it;
  - the public access (ingress, login) lives in another repository, `namespace-cran-mirror`: copy the manifests here
    without the password hash, or say that they are the lab's infrastructure;
  - `README.md` still opens like the proposal ("This project proposes", "Planned capabilities"), misspells the mirror as
    `cran.m2.ai`, and says `cassandra_init.sh` creates one batch table (it is 10, and 5 `rt_*`).
- **Done when:** someone who did not write the scripts got from a fresh clone to a dashboard with data by the README alone.

---

## Before the freeze

### BL-C Release-to-download lag

- **Lead:** Mateusz (PySpark). **Taken by:**
- **Why:** Milestone 1 deliverable 2 (version adoption and lag analytics) and business case C. Method: peak detection
  on the hourly series after the release timestamp, plus version migration curves.
- **State:** the Spark job `release_lag` (`src/spark/jobs/release_lag.py`) fills `batch_release_lag`, runs daily in
  the DAG `spark_batch` on stage and prod and feeds the Version adoption page. Method: a release is a `ReleaseEvent` or
  tag creation; its tag's version number is matched with `package_version` of the downloads (`.` and `-` alike); the lag
  is the time from the release to the hour with the most downloads of that version within the horizon, reported once
  the horizon has been observed and the version had enough downloads. The defaults are 14 days and 10 downloads;
  stage and prod use 7 and 5, because their data starts on 2026-12-06. `cran/*` is its own `source`. The synthetic dev
  data matches no release (use `deploy/seed_dev_from_stage.sh`).
  The inputs:
  - `package_name` and `package_version` in `/data/clean/cran_mirror_package_downloads`;
  - `event_ts`, `release_tag`, `packages` and `repo_name` in `/data/clean/github_repo_updates`.
- **Already decided:** `cran/*` repositories are CRAN's own publication mirror. They are pushed after a version is
  accepted, so they are not upstream releases and must be kept apart (`poller/README.md`; on dev, 11 of 136
  `ReleaseEvent`s were from `cran/*`).
- **Decided in the job:** the source is the `repo_name` prefix, with no change to the clean schema; a tag matches a
  version by the number at its end, with `.` and `-` alike (`v1.2.3` is `1.2.3`, `1.2-3` is `1.2.3`).
- **To decide:** the horizon (7 days on the VMs, 14 by default; from 2027-01-03 there are 28 days of history) and the minimum
  downloads (5 or 10), and whether a version CRAN accepted after the horizon should be measured too.
- **History:** GitHub returns at most 90 days and 300 events per timeline, and only on the poller's first poll. Prod
  kept 30 days from its first sweep.
- **Done when:** the lags from real data have been looked at, and the method and the chosen horizon are in
  `deliverables/Milestone_4_notes.md`.

---

## Optional

### BL-F Package activity clustering (optional)

- **Why:** Milestone 2 task F: k-means on download and release features, giving active vs dormant packages for the
  mirror health view. It is marked optional there.
- **Depends on:** nothing left (release features: `batch_release_lag`). The table would be `batch_package_activity`.

---

## Tests

### TEST-1 Re-run the manual tests and keep the output

- **Lead:** Łukasz (testing). **Taken by:**
- **Why:** these tests were run once by hand on 2026-12-06 with throwaway scripts, so there is no evidence to
  submit. The test document must show objective, steps, expected result and actual result
  (`deliverables/milestone_2_reqs.md`).
- **Tests** (UP-05 to UP-09 in `deliverables/Milestone_3_Tests.tex`; setup and expected numbers in
  `deliverables/Milestone_3_notes.md`, "Tests to add"):
  - Filebeat behaviour;
  - Kafka failover with 3 nodes;
  - GeoIP (DAG, Spark job, stale rows, spot checks);
  - the health endpoint ("Monitoring").
- **Commit the logs.** The Milestone 3 test document names logs in `deliverables/test_logs/{unit,compaction,flink_restart}/`
  as evidence, but `*.log` is git-ignored and only `results.json` is in the repository. They exist on Mateusz's machine:
  `git add -f deliverables/test_logs/{unit,compaction,flink_restart}`.
- **Done when:** the scripts are in `tests/`, the logs or screenshots are in `deliverables/test_logs/`, and both are committed.

### TEST-2 e2e suite: FA-05 and the Milestone 2 cases

- **Lead:** Mateusz (Airflow). **Taken by:**
- **Why:** the final test document must include the cases of all milestones. The 21 of Milestone 2 passed, but only
  `results.json` was kept, not their logs.
- **State:**
  - FA-05 (the watch-list built by the DAG and handed to the poller via Kafka) has never been verified end to end;
  - `deliverables/test_generated/*.tex` still describes the old FA-05;
  - the Milestone 2 test document calls `deploy/start_logs.sh`, which is now `deploy/dev_start_logs.sh`.
- **Run:** on a started dev stack, `python tests/e2e/run_e2e.py` (with the venv from `tests/e2e/requirements.txt`),
  then `tests/e2e/make_tex.py`. Each case writes its log to `deliverables/test_logs/<ID>.log`.
- **Done when:** every FA/FP case passes, the generated LaTeX is up to date, and the logs are committed.

### TEST-3 Failure cases not tested yet

- **Lead:** Łukasz (benchmarking and stress testing). **Taken by:**
- **Cases:** UP-14 to UP-18 in `deliverables/Milestone_4_notes.md`, section 7: two Kafka brokers down, Kafka failover on a
  real VM, Filebeat moved between the VMs, a topic that stops growing, Uptime Kuma. UP-12, UP-13 and AM-10 are in SL-1.
- **Done when:** each case has a logged result (pass or a known limit).

### TEST-4 End-to-end test of the complete solution

- **Lead:** Łukasz (testing). **Taken by:**
- **Why:** functional tests of the complete end-to-end solution are required. `tests/e2e/run_e2e.py` stops at Kafka and HDFS:
  nothing follows a record through Spark, the speed layer, Cassandra and the dashboard.
- **Cases:** E2E-01 to E2E-03 in `deliverables/Milestone_4_notes.md`, section 7: a mirror request through the live path, the
  same request through the batch path, and a GitHub release.
- **Done when:** the three cases run from a script in `tests/e2e/` and their logs are committed.

---

## Report

### DOC-4 Report, slides and test document

- **Lead:** Jakub (documentation; he submits), with every member for their own part. **Taken by:**
- **Everything needed is in `deliverables/Milestone_4_notes.md`:** the requirements, what each section can reuse and what it
  misses, the slides, the results to fill in, the test cases.
- **Steps:**
  1. Choose the freeze date, after ML-B has its 28 days.
  2. Every member: a row on their contributions (software, reports, tests), the GenAI tools they used and an estimate of the
     time saved.
  3. Fill in section 6 of the notes (results), or say what was not done and why.
  4. Write the two new sections, business assessment and impact analysis.
  5. On the freeze date: numbers and screenshots from one VM.
  6. Write the three LaTeX files from the notes and the Milestone 3 sources, build, copy the PDFs to `deliverables/pdf/`.
- **Done when:** the three PDFs and the repository are submitted. All members attend the 90-minute presentation session.

---

## Small

### SMALL items

- **Docs that lag behind the code** (final touches):
  - `deploy/README.md` and the comments in `docker-compose.yml` count only the ingest jobs' 7 slots; with the speed layer it
    is 11 of 14 (SL-1);
  - `src/streamlit/REQUIREMENTS.md` counts 14 existing tables (it is 15, 10 `batch_*` and 5 `rt_*`), says prod has only the
    first three batch tables, and still asks for the Deliverable 3 requirements.
- **Client IPs.** They are personal data: the Mirror health page shows them behind one shared login, and nothing deletes the
  raw log lines in HDFS. Mask them and set a retention, or name both as limits in the impact analysis (DOC-4).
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
