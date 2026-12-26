# Notes for Milestone 4 (final)

The one place for Milestone 4 until the report, slides and test document are written: the requirements, what each section
can reuse, what is missing, the test cases and the results. Tasks are in `BACKLOG.md`. Milestones 1 to 3 are submitted and
are not edited; `Milestone_3_notes.md` is closed, so new facts go here, with a date and how they were checked.

## 1. Requirements

Official text, condensed. **It names no deadline**; add it here when it is known.

- **Aim:** finish all components; present the key elements and the final results **from a business perspective**.
- **Presentation session:** a 90-minute slot, all team members must attend, and are expected to ask other teams questions
  and give feedback.
- **To pass:** all project reports submitted, and at least 50% of the points of this milestone.
- **Submitted by the project manager (Jakub):** `TeamName_Report.pdf`, `TeamName_Presentation.pdf`, `TeamName_Tests.pdf`,
  and the final Git repository with **all scripts and instructions to provision the infrastructure and run the project**.
  Our sources still say `TeamName`: agree on the name.

## 2. Report

The section list is new and no longer asks for "updates to the previous report", so the report must stand on its own:
"as described in PM2" does not work any more. LaTeX style, macros and diagrams: start from `Milestone_3.tex`.

| Required section | Reuse | Missing |
|---|---|---|
| **Project deliverables:** outcomes for the user, expected benefits, business process diagram of the core use case | M1 §1–2; M2 "Project Description from Milestone 1", `figures/fig_business_process.jpg` | Rewrite with real results. "Adoption in Poland" no longer fits: 1.6% of downloads come from Poland. Check that the diagram matches what was built |
| **Data sets:** all sources, conceptual data model | M2 "Conceptual Data Model" (entity diagram, data set and quality tables) | Add DB-IP (M3 §1); update volumes and quality from real data |
| **EDA:** plots, histograms, **feature importance, correlations** | M3 §2 (statistics, findings, dashboard screenshots) | No correlations and no feature importance exist; the only histogram is the release lag one (EDA-2). The jump on 13 December (EDA-1) |
| **System architecture:** description, diagrams | M3 §3 (Lambda diagram, `spark_batch` chain, technologies); M2 "Environments and Deployment" | Section 5 below: what changed since |
| **Ingestion and transformation:** preprocessing, rules for missing data, aggregation, variable selection | M2 "Data Acquisition and Transformation"; M3 §4 | Variable selection: why these 28 session features (`src/spark/jobs/heavy_clients.py`), and those of the forecast |
| **Analytical module:** model variants, key metrics | M3 §5 (speed and batch jobs, temporal join, replay check, PoC design) | Every model result on real data (ML-B, BL-A); latency (SL-1) |
| **Results and business assessment:** outcomes, quality from a business view | Table in section 3 | New section |
| **Impact analysis:** economic, ethical, social | Material in section 3 | New section |
| **GenAI use:** all tools, **estimated boost of work efficiency** | M1 §6; `conversations/` | The estimate, from every member (section 3) |
| **Team contributions:** each member's final contributions to software, reports and tests | Allocation table in M1 §7 | A table member × software / reports / tests. M2 and M3 only pointed to M1; that is not enough here |

Must also stay in: the DB-IP attribution (CC BY 4.0), the known limits (section 5), and the heavy-client result from real
data only (PR-AUC 1.000 on the synthetic history is not a result: it replays one hour).

## 3. Material for the new sections

**Promised and delivered** (final state on the freeze date):

| Promise (M1, M2) | State 2026-12-26 | Missing |
|---|---|---|
| 1. Real-time demand dashboard | Done: live top packages, velocity, surge alerts with their release | Latency not measured |
| 2. Version adoption and lag | Done: lag per release, version migration curves | Final horizon (BL-C) |
| 3. Mirror health view | Partly: errors, traffic, data quality | Bot share (ML-B), active vs. dormant packages (BL-F) |
| Case A, load forecast | Not started | BL-A |
| Case B, heavy clients | PoC on synthetic data | ML-B |
| Case C, release-to-download lag | Done | BL-C |

**Business findings so far** (stage, 6–21 December, from M3): load is concentrated by client, not by package (Microsoft's
network: 14% of downloads from 156 addresses; the top 100 packages: 1.4%), so capacity is a matter of a few clients;
no server errors in 3.8 M requests; a release reaches its download peak a median 126 h after GitHub.

**Impact analysis, points to develop:**

- *Economic:* capacity and maintenance planning for the mirror operator; evidence for a rate limiter; the cost of two VMs.
- *Ethical and legal:* client IP addresses are personal data. HDFS keeps the raw log lines with them and **nothing deletes
  them** (Kafka drops them after 30 days on prod); the Mirror health page shows raw IPs behind one shared login. State a
  retention rule and masking, or name them as a limit. A model that flags "heavy" clients can hit universities or
  companies behind one address: it is meant to tune a limiter, not to block.
- *Social:* a free service for the R community; maintainers see adoption; popularity counts can mislead, since crawlers and
  CI make up much of the traffic.

**GenAI:** `conversations/` holds 19 files: 17 with Claude or Claude Code, 2 with Copilot; 9 from Mateusz, 6 from Jakub, 4
from Aleks. Ask every member, Łukasz too, which tools they used, for what, and for their estimate of the time saved. Nobody
has measured it, so the report should call it an estimate and say how it was made.

**Contributions:** each member writes their own row. The Git history is only a cross-check: it misses design, reviews and
work on the VMs.

## 4. Slides

Business results first. The time per team is not given; M3 had 20 slides for 5–7 minutes. Reuse the M3 deck: goal,
architecture, topics, data findings, Lambda chart, release pulse. New: latency (median, p90 against 5–10 s), heavy
clients (model against the best rule), forecast against the baseline, promised and delivered, impact, what we learned.
The address to show is `bigcran.mi2.ai/main/dashboard`.

## 5. Changed since Milestone 3

| Milestone 3 says | Now | Where |
|---|---|---|
| Prod runs the ingest, compaction and the first three batch jobs | The same version as stage since 2026-12-21: 7 Flink jobs, 7 daily Spark jobs, 10 `batch_*` and 5 `rt_*` tables, the dashboard. Public health check 2026-12-26: both VMs OK, 7/7 jobs, 2/2 TaskManagers, all five topics growing | `deploy/prod.env` |
| Cassandra heap: 4 GB on stage | Also on prod | `deploy/prod.env` |
| "If one [TaskManager] dies, its jobs restart on the other" | Tested on 2026-12-14 with the 3 ingest jobs (7 slots). With the speed jobs 11 of 14 slots are used and one TaskManager has 7, so some jobs would have to wait. From the settings, **not tested** (UP-13) | `docker-compose.yml` |

**Known limits to state:** 2.9% of the releases arrive more than 6 h late and are missed by the speed layer; up to 60 s of
records are counted twice in `rt_*` after a restart; the batch views correct both.

**Decisions still to make:** the horizon and minimum downloads of the release lag (BL-C); the 11 slots (SL-1); whether the
model is scored live in Flink or that stays future work (ML-B).

## 6. Results to fill in

| What | Value | Task |
|---|---|---|
| Latency, log line to `rt_mirror_minute`: median, p90, max | – | SL-1 |
| Heavy clients: PR-AUC, ROC-AUC, recall at precision 0.8 for the rule, logistic regression and gradient boosting; difference to the rule with 95% interval; both controls; source-session split; seeds | – | ML-B |
| Forecast: MAE and MAPE against the seasonal baseline | – | BL-A |
| Release lag with the final horizon | – | BL-C |
| Reject rates on stage and prod (`batch_data_quality`; `poller/scripts/check_run.py` for GitHub) | – | DOC-4 |

**Freeze date:** not chosen. Take all numbers and figures from one VM and one window. The dashboard shows the last 30 days,
so from about 2027-01-05 on it loses the first days (the data starts on 2026-12-06). Name the screenshots
`figures/m4_dash_{overview,realtime,lambda,pulse,geography,health,quality,adoption}.png`, cropped like the `m3_dash_*.png`.

## 7. Test document

Required: test cases **from all milestones**, functional tests of the **complete end-to-end solution**, the final evaluation
of the analytical module with performance measures of the classifiers and other models, all as tables with objective,
steps, expected and actual result.

| Cases | From | To do |
|---|---|---|
| FA-01 to FA-08, FP-01 to FP-06, Q-01 to Q-07 (21, all passed) | M2, `tests/e2e/run_e2e.py`, `test_logs/results.json` | Re-run: the logs were never committed and FA-05 describes the old watch-list (TEST-2) |
| AM-01 to AM-09, UP-01 to UP-11, ML-00 | `Milestone_3_Tests.tex` | Copy; re-run UP-05 to UP-09 and keep the logs (TEST-1). Setup: `Milestone_3_notes.md`, "Tests to add" |
| ML-01 to ML-06 | `Milestone_3_Tests.tex`, pending | Run on real data (ML-B, BL-A) |
| 281 unit tests in 5 suites | `Milestone_3_Tests.tex` | Re-run on the freeze date |
| E2E-01 to E2E-03, AM-10, UP-12 to UP-18 | below | New, none run yet |

| New case | Steps | Expected | Task |
|---|---|---|---|
| E2E-01 Mirror request, live path | On dev, write a marker download line into the log; follow it through `cran_mirror_logs`, `_clean`, `cran_mirror_package_downloads` into `rt_mirror_minute`; read it with the dashboard's data layer | Counted once in the right minute | TEST-4 |
| E2E-02 Mirror request, batch path | The same line: Parquet in HDFS, then a run of `spark_batch`, then `batch_package_daily_downloads` and `batch_mirror_hourly`; compare with the live count | The same count in both layers | TEST-4 |
| E2E-03 GitHub release | Send a marker release to `github_repo_updates` and later downloads of its version; read `rt_github_releases` and, with a short `LAG_HORIZON_DAYS`, `batch_release_lag` | The release and its lag appear | TEST-4 |
| AM-10 Latency of the live views | On stage, for at least one hour: from the arrival of a line in Kafka to the write of its minute | Within 5–10 s, or a limit with its reason | SL-1 |
| UP-12 JobManager restart, 7 jobs | On dev: restart `jobmanager`; compare `rt_mirror_minute` with HDFS | 7 jobs RUNNING, one copy each; at most 60 s of records repeated | SL-1 |
| UP-13 Loss of a TaskManager, 7 jobs | With `ha` and the speed jobs: stop `taskmanager2`, list running and waiting jobs, start it | Jobs that find slots run, the others wait, health reports it; all 7 run afterwards | SL-1 |
| UP-14 Two Kafka brokers down | Throwaway 3-node project: stop brokers 1 and 2, send marker lines through Filebeat, start both | Writes stop (min ISR 2); no acknowledged line is lost; delivery resumes | TEST-3 |
| UP-15 Kafka failover on a real VM | On stage: stop one broker for 10 minutes under live traffic | As UP-05: writes continue with ISR 2, no under-replicated partitions afterwards | TEST-3 |
| UP-16 Filebeat moved between the VMs | Point it at the other VM with its registry kept; compare with the mirror's log file | No line lost or sent twice | TEST-3 |
| UP-17 Topic that stops growing | On dev: stop the log generator, poll `/health/data` beyond 600 s | FAIL for the topics that stopped, OK after the start | TEST-3 |
| UP-18 Uptime Kuma alert | Stop one service on stage | Kuma reports the outage and the recovery | TEST-3 |
