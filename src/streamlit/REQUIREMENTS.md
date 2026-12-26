# Dashboard requirements

Requirements and data contract of the Streamlit dashboard in `src/streamlit/`: what it shows, which
analytics, and which Cassandra tables it reads. Written 2026-12-18, brought up to date 2026-12-21; keep it in
step with the code. Status: every page is implemented and runs on stage; elements whose table does not exist
yet show which task fills it.

## Purpose and scope

The dashboard is a Streamlit app with three views. Each view matches one user-facing deliverable from Milestone 1, and Milestone 2 (“Presentation to end users”) fixes which analytical task feeds which view. It reads only from the Cassandra keyspace `cran_analytics`, has no local state, and runs as a compose service next to the rest of the stack.

| View | Milestone 1 deliverable | Main users | Analytical tasks (Milestone 2) |
| --- | --- | --- | --- |
| Real-time demand | 1. Real-time demand dashboard | Mirror operator (MI2.ai) | E. Top packages and error rates (stream), D. Surge detection |
| Version adoption and lag | 2. Version adoption and lag analytics | R package maintainers, analysts | C. Release-to-download lag, E. history |
| Mirror health | 3. Mirror health view | Mirror operator | A. Load forecast, B. Bot / CI detection, F. Active vs dormant packages (optional), errors |

Milestone 2 also promises one chart that merges real-time and historical data, by reading both the `rt_*` and `batch_*` tables. Besides these three, the app has an **Overview** page and a **Geography and networks** page. The latter is built on the GeoIP batch views that were added after Milestone 2, and it is the richest data available today.

Out of scope: writing to any store, user accounts, and alerting outside the app. Surge alerts appear as a banner and a table inside the app.

## Data available today

Stage has 14 of the 20 tables of the data contract: nine `batch_*` tables filled by Spark and five `rt_*` tables
filled by the Flink speed layer. Prod has only the first three batch tables so far. What is missing needs a model
(heavy clients, load forecast, live scores) or the optional activity clustering.

### Cassandra, keyspace cran_analytics (what the dashboard reads)

The first three batch tables, whose definitions the other ones follow:

| Table | Key | Columns | Filled by | Refresh |
| --- | --- | --- | --- | --- |
| `batch_package_daily_downloads` | (package\_name), day DESC | downloads, failed\_requests, unique\_ips, source\_downloads, windows\_downloads, macos\_downloads, computed\_at | Spark `package_daily_downloads` | Daily (DAG `spark_batch`) |
| `batch_daily_downloads` | (day) | downloads, failed\_requests, unique\_ips (distinct over all packages), source\_downloads, windows\_downloads, macos\_downloads, active\_packages, computed\_at | Spark `package_daily_downloads` | Daily (DAG `spark_batch`) |
| `batch_location_daily_downloads` | (day), country\_iso, region, city | country\_name, latitude, longitude, downloads, unique\_ips, failed\_requests, geoip\_db, computed\_at | Spark `geo_daily_downloads` | Daily. Truncated and rewritten on every run |
| `batch_network_daily_downloads` | (day), asn | as\_org, downloads, unique\_ips, failed\_requests, geoip\_db, computed\_at | Spark `geo_daily_downloads` | Daily. Truncated and rewritten on every run |

The other tables are listed under "Data contract" below.

“downloads” means the same thing in all three tables: successful GET requests for a package file (`.tar.gz`, `.tgz`, `.zip`). So a day’s total is identical in each. Unknown locations are stored as country `ZZ` and ASN 0.

Query-pattern limits to design around:

- `batch_package_daily_downloads` is partitioned by package, so “top packages” needs a full scan there; `batch_top_packages` serves the ranking instead.
- The geo tables are partitioned by day, so one day or a short range costs one partition per day.
- For a few seconds during each Spark run, the geo tables are empty. The dashboard should show “refreshing” rather than zeros.

### Kafka topics and HDFS zones (sources for new tables)

| Data | Kafka topic (Avro) | HDFS path | Fields useful to the dashboard |
| --- | --- | --- | --- |
| Every mirror request | `cran_mirror_logs_clean` | `/data/clean/cran_mirror_logs/dt=/hr=` | event\_ts, ip, http\_method, path, status, bytes\_sent |
| Package downloads | `cran_mirror_package_downloads` (key package\_name) | `/data/clean/cran_mirror_package_downloads/dt=/hr=` | event\_ts, ip, package\_name, package\_version, artifact\_type, target\_system, outcome |
| GitHub events | `github_repo_updates_clean` (key repo\_name) | `/data/clean/github_repo_updates/dt=/hr=` | event\_type, event\_ts, fetched\_ts, repo\_name, org\_login, packages\[\], ref\_type, release\_tag |
| Rejected records | `*_bad` raw zones | `/data/raw/*_bad` | reject\_reason (data quality) |
| Watch-list | `github_repo_list` | `/data/raw/github_repo_list` | package, owner, repo, tier |

`bytes_sent` exists only on the request stream, not on downloads, so bandwidth, the HTTP status breakdown and non-package requests come from `cran_mirror_logs_clean` (`batch_mirror_hourly`, `batch_mirror_daily_requests`, `rt_mirror_minute`).

### What the data looks like (sample hour, example_data/cran_logs_1h.txt)

| Measure | Value |
| --- | --- |
| Requests in one hour | 7,420 (about 2 per second), all GET |
| Package file requests | 1,866 (25%): 724 macOS, 601 Windows, 541 source; 296 from Archive/ |
| Distinct packages downloaded | 1,086; the busiest got 9 |
| Distinct client IPs | 6,118; the top 10 make 9.7% of requests |
| Status | 7,393 2xx, 26 4xx, 1 3xx, no 5xx |
| Bytes served | 2.3 GB |
| Health monitor 192.168.95.3 | 480 requests (6.5%); excluded from clean data since 6 Dec |

Two consequences follow. Per-package counts per minute are 0 or 1, so live per-package charts would be noise, and the live view should rank packages over 15 to 60 minutes and count distinct IPs. Errors are rare, so the error rate needs a longer window or absolute counts to show anything.

## MLflow

No MLflow model can feed the dashboard yet. The server works, but its only experiment is a proof of concept on synthetic data, nothing is registered, and no job writes predictions anywhere the dashboard can read. The dashboard should therefore read model outputs from Cassandra and never call MLflow directly.

### Setup

- MLflow 3.18 tracking server and model registry (service `mlflow`, port 5000), with a Postgres backend and artifacts served by the server under `/mlartifacts`.
- The Spark image has `mlflow` and `scikit-learn`, and jobs log to `http://mlflow:5000`.
- The smoke test `mlflow_check.py` logs to the experiment `connectivity-check` and registers nothing.

### Experiment heavy-clients-poc (business case B, bot / heavy-client detection)

| Aspect | Current state |
| --- | --- |
| Unit | A client session: one IP’s requests with gaps of 30 min or less, scored after 3 or more requests and 5 or more minutes |
| Label | “Heavy”: 10 or more requests across 3 or more distinct 5-minute windows within the first hour |
| Features | 28 session features: request rate and gaps, distinct packages, shares by target system, index, archive, web, R base, 4xx, 304, partial and repeated paths, hour of day |
| Models | Logistic regression and HistGradientBoosting against the best single-feature rule |
| Metrics logged | PR-AUC, ROC-AUC, recall at precision 0.8, ΔPR-AUC against the baseline with a 95% bootstrap interval, verdict tag (pass, fail, inconclusive) |
| Data | 21 days training plus 7 validation from `/data/clean/cran_mirror_logs` |
| Result | PR-AUC 1.000 on the synthetic dev history. Not credible, and the control runs were never done |
| Registry | Models are logged as run artifacts only. None is registered |

Prod has collected real logs since 6 Dec, so 28 days of history arrive around 3 Jan 2027, unless older mirror logs are backfilled first.

### Models the dashboard expects and their status

| Model | View | Status | What the dashboard needs from it |
| --- | --- | --- | --- |
| B. Heavy-client classifier | Mirror health | PoC only | A table of scored sessions or a daily share of heavy traffic |
| A. Hourly load forecast | Mirror health | Not started | A forecast table with lower and upper bounds per hour |
| C. Release-to-download lag | Adoption | Built (statistics, not ML): `batch_release_lag` | A lag table per package and version |
| F. Activity clustering | Mirror health | Optional, not started | A cluster label per package |

The dashboard can show model quality (PR-AUC, the last training date) from a small `batch_model_runs` table that the training job writes alongside MLflow. That keeps MLflow off the dashboard’s network path.

## Dashboard pages and analytics

The app has five pages. One sidebar is shared by all of them: a date range (default: the last 30 days, in UTC), a package search, and a “data as of” line showing the newest `computed_at`. Each element below lists its source table. Elements whose table doesn’t exist yet are marked with the task that creates it. Until then they show an empty state that names the missing task, never fake data.

### 1. Overview and historical demand (available now)

The landing page: “How busy is the mirror and what do people download?”

| Element | Analytic | Source | Ready |
| --- | --- | --- | --- |
| KPI tiles | Downloads on the last complete day and change against the 7-day average; unique IPs; failed requests; active packages (at least 1 download) | `batch_daily_downloads` | Now |
| Daily downloads line | Total per complete day over the range, with a 7-day rolling mean | `batch_daily_downloads` | Now |
| Platform split | Source, Windows and macOS downloads per complete day, as a 100% stacked area | `batch_daily_downloads` | Now |
| Top-N packages table | Rank by downloads over the last day, 7, 30 or 90 days, with unique IPs, downloads per IP and a 30-day sparkline | `batch_top_packages` (falls back to `batch_package_daily_downloads`) | Now |
| Package drill-down | One package: daily downloads, unique IPs, platform split, failed requests | `batch_package_daily_downloads` | Now |
| Concentration | Share of downloads from the top 10 and top 100 packages (long-tail curve) of the chosen window | `batch_top_packages` | Now |

### 2. Geography and networks (available now)

“Where do downloads come from, and how much of it is cloud or CI rather than people?”

| Element | Analytic | Source | Ready |
| --- | --- | --- | --- |
| World map | Downloads per country (choropleth) plus city bubbles from latitude and longitude | `batch_location_daily_downloads` | Now |
| Poland focus | Share of downloads from PL; top Polish regions and cities | `batch_location_daily_downloads` | Now |
| Country table | Downloads, unique IPs, downloads per IP, failed requests; trend over the range | `batch_location_daily_downloads` | Now |
| Top networks (ASN) | Downloads and the daily sum of unique IPs per AS organisation, with downloads per IP and day to expose heavy clients. Distinct IPs over the whole period: `src/spark/jobs/network_clients.py` | `batch_network_daily_downloads` | Now |
| Cloud vs consumer | Share of downloads from cloud or hosting ASNs (Amazon, Google, Microsoft, Hetzner, OVH…) against ISPs, per day | `batch_network_daily_downloads` plus a static ASN category list in the app | Now |
| Attribution | “IP geolocation by DB-IP” with a link, required by CC BY 4.0 | – | Now |

### 3. Real-time demand (speed layer)

“What is happening on the mirror right now?” The page auto-refreshes every 5 s.

| Element | Analytic | Source | Ready |
| --- | --- | --- | --- |
| Live counters | Requests and downloads today with the growth since the last refresh, the current minute so far, the age of the newest request counted | `rt_mirror_minute` | Now |
| Live KPIs | Requests per minute, downloads per minute, bytes per second, error rate over the last 5 complete minutes | `rt_mirror_minute` | Now |
| Live top-N | Top 20 packages over the last 15 min and 60 min, ranked by distinct IPs | `rt_top_packages` | Now |
| Surge alerts | Hours with at least 20 client IPs for a package, 3 times its 24 h average or more (task D), with the factor and, about 6 h later, the GitHub release behind it. Last 7 days | `rt_surge_alerts` | Now |
| Release pulse | Downloads of each package since its latest release of the last 7 days, the released version apart (temporal join, about 6 h behind) | `rt_release_pulse` | Now |
| Recent releases | GitHub ReleaseEvents and tag creations from the last 48 h on watched upstream repos (no `cran/*`) | `rt_github_releases` | Now |
| Today so far | Downloads of the complete days of the batch view, with today’s live count: the merged real-time and batch chart promised in Milestone 2 | `rt_mirror_minute` + `batch_mirror_hourly` | Now |

### 4. Mirror health (partly available)

“Is the mirror healthy, and what load is coming?”

| Element | Analytic | Source | Ready |
| --- | --- | --- | --- |
| Failed requests trend | Failed download requests per day, overall and per package | `batch_package_daily_downloads` | Now |
| Status breakdown | Requests per day by status class (2xx, 3xx, 404, other 4xx, 5xx) and by request type (package, index, web, archive) | `batch_mirror_daily_requests` | Now |
| Bandwidth | GB served per hour and day, peak hour | `batch_mirror_hourly` | Now |
| Heavy-client share | Share of sessions and requests classified as heavy per day; table of flagged clients (IP, ASN, country, rate) | `batch_heavy_clients_daily` (new) | ML-B |
| Load forecast | Next 7 days of hourly downloads with a confidence band, against actuals; suggested low-traffic maintenance windows | `batch_load_forecast` (new) | BL-A |
| Active vs dormant packages | Packages split by recent downloads and GitHub activity (optional clustering, task F) | `batch_package_activity` (new) | BL-F / BL-C |
| Data quality | Rejected records per day, source and reason, and the rejected share of all records (rows with reason `accepted` hold the records that passed) | `batch_data_quality` | Now |

### 5. Version adoption and lag

“How fast does a new release get picked up in Poland?” This page can be a tab inside the package drill-down.

| Element | Analytic | Source | Ready |
| --- | --- | --- | --- |
| Release timeline | Measured GitHub releases of a package, overlaid on its daily downloads | `batch_release_lag`, `batch_package_daily_downloads` | Now |
| Lag per release | Hours from the release tag (and from the `cran/*` publication) to the peak hour of that version's downloads | `batch_release_lag` | Now |
| Version migration curve | Share of downloads per version per day after a release (stacked area) | `batch_package_version_daily`  | Now |
| Lag distribution | Histogram of lag across all measured releases, upstream and `cran` apart; median, p90 | `batch_release_lag` | Now |
| Old versions still in use | Served package files of the last 30 days, current versions against files under `Archive/` | `batch_mirror_daily_requests` | Now |

## Data contract: tables the dashboard reads

The contract has 20 tables. 14 exist: 9 `batch_*` and 5 `rt_*`. 6 are still missing: `batch_heavy_clients_daily`, `batch_load_forecast`, `batch_package_activity`, `batch_model_runs`, `rt_client_scores` and `rt_heavy_share_minute`; their columns are proposals for the owners of each job to confirm. Each table is shaped for one query, following the Milestone 2 rule of one Cassandra table per query. Every table carries `computed_at`, so the sidebar can show freshness.

### Batch tables (Spark, daily through Airflow)

| Table | Primary key | Columns | Source in HDFS | Owner task |
| --- | --- | --- | --- | --- |
| `batch_top_packages` | ((as\_of), package\_name) | downloads\_{1,7,30,90}d, unique\_ips\_{1,7,30,90}d, rank\_{1,7,30,90}d | package\_downloads | Spark `package_aggregates` (exists). Replaces `batch_top_packages_daily`, which cannot rank a month: a package that is 150th every day is in no day's top 100. One snapshot per day, windows ending on `as_of`, unique\_ips distinct over the window; the newest partition is the full ranking |
| `batch_mirror_daily_requests` | ((day), status\_class, request\_type) | requests, bytes\_sent, unique\_ips | clean/cran\_mirror\_logs | Spark `mirror_aggregates` (exists) |
| `batch_mirror_hourly` | ((day), hour) | requests, downloads, bytes\_sent, unique\_ips, failed\_requests | clean/cran\_mirror\_logs, package\_downloads | Spark `mirror_aggregates` (exists; also the input for BL-A) |
| `batch_package_version_daily` | ((package\_name), day, version) | downloads, unique\_ips | package\_downloads | Spark `package_aggregates` (exists) |
| `batch_release_lag` | ((package\_name), release\_ts, tag, source) | version, repo\_name, peak\_ts, peak\_downloads, lag\_hours, downloads\_7d | github\_repo\_updates + package\_downloads | Spark `release_lag` (exists) |
| `batch_heavy_clients_daily` | ((day), ip) | session\_count, requests, heavy\_score, asn, country\_iso | clean/cran\_mirror\_logs + model | ML-B |
| `batch_load_forecast` | ((forecast\_date), target\_hour) | predicted, lower, upper, model\_version | batch\_mirror\_hourly + model | BL-A |
| `batch_package_activity` | ((snapshot\_date), package\_name) | downloads\_30d, releases\_90d, cluster | several | BL-F (optional) |
| `batch_data_quality` | ((day), source, reason) | records (reason `accepted` = records that passed) | raw/\*\_bad, clean/cran\_mirror\_logs, clean/github\_repo\_updates | Spark `data_quality` (exists) |
| `batch_model_runs` | ((model\_name), trained\_at) | mlflow\_run\_id, metric\_name, metric\_value, verdict | MLflow run | ML-B, BL-A |

### Real-time tables (Flink, TTL 48 h unless noted)

| Table | Primary key | Columns | Source topic |
| --- | --- | --- | --- |
| `rt_mirror_minute` | ((day), minute) | requests, downloads, bytes\_sent, errors\_4xx, errors\_5xx, unique\_ips, updated\_at (newest request counted) | cran\_mirror\_logs\_clean, cran\_mirror\_package\_downloads |
| `rt_top_packages` | ((window), rank) with window in {15m, 60m} | package\_name, downloads, unique\_ips, updated\_at | cran\_mirror\_package\_downloads |
| `rt_surge_alerts` | ((day), detected\_at, package\_name) | window\_count, baseline, factor, release\_tag, hours\_since\_release, release\_checked\_at | cran\_mirror\_package\_downloads (+ github\_repo\_updates\_clean). The row is written at detection; the three release columns are filled about 6 h later by the temporal join, so an empty `release_checked_at` means "release check pending", not "no release". Upstream releases only, never `cran/*`; about 3% of releases arrive later than 6 h and are not matched |
| `rt_release_pulse` (TTL 30 days) | ((day), release\_ts, package\_name) | repo\_name, release\_tag, downloads\_since, unique\_ips\_since, new\_version\_downloads, updated\_at | cran\_mirror\_package\_downloads + github\_repo\_updates\_clean (temporal join, 7-day horizon, about 6 h behind). The mirror syncs once a day, so show it by day |
| `rt_github_releases` | ((day), event\_ts, repo\_name), TTL 30 days | event\_type, release\_tag, packages | github\_repo\_updates\_clean (upstream repositories only; `cran/*` events arrive about a day late and stay in the batch views) |

The 30-day TTL on `rt_github_releases` follows the team’s earlier decision (21 to 30 days for release tables). It still needs a justification in the Deliverable 3 report.

### Live model outputs (end state)

In the final version, models are trained in Spark, registered in MLflow, and loaded by Flink for live scoring, as Milestone 2 planned. The dashboard still reads only Cassandra. Flink writes the scores, and the dashboard shows them next to the live counts.

| Table | Primary key | Columns | Written by |
| --- | --- | --- | --- |
| `rt_client_scores` (TTL 48 h) | ((day), ip, session\_start) | heavy\_score, is\_heavy, requests\_so\_far, rate\_per\_min, model\_version, scored\_at | Flink job loading the heavy-client model from the MLflow registry (ML-B) |
| `rt_heavy_share_minute` (TTL 48 h) | ((day), minute) | sessions, heavy\_sessions, requests, heavy\_requests | Same Flink job |
| ~~`rt_forecast_vs_actual`~~ (dropped 2026-12-21) | | | The page joins `batch_load_forecast` with the hourly sum of `rt_mirror_minute` instead |

The model version is stored on every scored row, so the dashboard can show which registered model produced the numbers on screen.

### Rules for the dashboard service

- It reads only, with `cassandra-driver`, over the compose network, at consistency ONE. It never connects to Kafka, HDFS or MLflow.
- The large batch reads (packages, locations and networks per day) and the daily history of “Today so far” are cached for 10 minutes. The real-time page refreshes its live part every 5 s and the release elements every 60 s.
- If a table is missing or empty, the element shows which task fills it.
- The health endpoint checks the service (`dashboard`).

## Phasing and open questions

1. **Done:** the app skeleton, the sidebar, the pages Overview and Geography and networks, a compose service and a health check.
2. **Done:** the Spark tables `batch_top_packages`, `batch_mirror_daily_requests`, `batch_mirror_hourly`, `batch_package_version_daily`, `batch_data_quality` and `batch_release_lag`.
3. **Done:** the speed layer, the Real-time demand page and the merged “today so far” chart.
4. **Open, with ML-B, BL-A and BL-F:** heavy-client share and live scores, load forecast, active vs dormant packages.

### Open questions

- The cloud vs consumer split uses a hand-kept list of ASNs in the app (`CLOUD_ASNS`); should `geo_daily_downloads` compute a category column instead?
- What are the Deliverable 3 requirements? They may ask for specific visualisations or a demo of model inference, which would change the priorities.
