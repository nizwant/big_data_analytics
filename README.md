# CRAN Poland Mirror Analytics

This project proposes an analytics system for Poland's CRAN mirror (`cran.m2.ai`). It correlates package downloads with GitHub releases to track R package demand and adoption across the Polish data science ecosystem.

## Planned capabilities

- Monitor popular packages, download surges, and mirror health, including HTTP errors and bot/CI traffic.
- Measure the time between GitHub releases and download peaks, and track version migration.
- Match CRAN packages to their upstream repositories using the `r-universe` `crantogit` mapping.

See [Milestone 1](deliverables/pdf/Milestone_1.pdf) for the project proposal and architecture.

## Running

The stack includes:

- **Kafka** 4.3.2 (KRaft; one node in dev, three with the `ha` profile) with the topics `cran_mirror_logs` (raw log lines), `cran_mirror_logs_clean` (validated records as Avro, schema in `schemas/cran_mirror_logs_clean.avsc`), `cran_mirror_package_downloads` (one record per package file download, Avro, schema in `schemas/cran_mirror_package_downloads.avsc`), `_schemas` (storage of the schema registry, compacted, 1 partition), `github_repo_updates` (raw GitHub events as JSON), `github_repo_updates_clean` (validated GitHub events with repeats removed, Avro, schema in `schemas/github_repo_updates_clean.avsc`), and `github_repo_list` (the watch-list snapshots of the Airflow DAG `github_watchlist`, one JSON message per row, kept 30 days instead of 7; topic auto-creation is disabled). With the `ha` profile (stage/prod) the cluster has three nodes, `kafka`, `kafka2` and `kafka3`, all broker and KRaft controller, so it keeps working with one node down: every topic has 3 replicas and a write is acknowledged once 2 have it (`KAFKA_REPLICATION_FACTOR=3`, `KAFKA_MIN_ISR=2`). Clients inside Docker use all three brokers as bootstrap servers (`KAFKA_BOOTSTRAP_SERVERS`), clients outside (Filebeat) the published ports of the VM's address: 9092, 9094 and 9095. The Flink jobs write with `acks=all`, idempotent producers and lz4-compressed batches, at least once (`src/pyflink/kafka_options.py` explains why not exactly once). The three voters are fixed when the data directories are formatted, so an existing single-node cluster cannot be turned into three: start `ha` with empty Kafka data directories. The three nodes share one VM, so they protect against the loss of a container or its disk, not of the VM.
- **Schema Registry** (Confluent, 8.4.1) at `<host>:8085`. It keeps its schemas in the Kafka topic `_schemas`, so they persist with the Kafka data and survive restarts. `deploy/schema_init.sh` registers every `schemas/*.avsc` as the subject `<file name>-value`, for example `cran_mirror_logs_clean-value`; changes must stay backward compatible (the registry rejects others). Describe a schema with `curl localhost:8085/subjects/cran_mirror_logs_clean-value/versions/latest`.
- **Health endpoint** (`src/healthcheck/`, service `health`, port 8099): one HTTP port for an uptime monitor such as Uptime Kuma. `GET /health` is 200 (`OK` or `WARN`) or 503 (`FAIL`) for Kafka, Registry, HDFS, Flink, Spark, Cassandra, Airflow, MLflow and the dashboard; `/health/data` checks that the topics still grow; `/health?strict=1` also fails on `WARN`; `/status` gives JSON. From outside the VMs it is at `http://bigcran.mi2.ai/main/health` and `/stage/health` (the paths above come after it, e.g. `/main/health/data`). Unit tests: `python -m pytest src/healthcheck` (needs `pytest` and nothing else). Setup in [deploy/README.md](deploy/README.md).
- **HDFS** 3.4.2 (1 NameNode + 1 DataNode with replication 1 in dev; 3 DataNodes with replication 2 on stage/prod via `COMPOSE_PROFILES=ha` and `HDFS_REPLICATION=2`) for the batch layer. The NameNode is formatted automatically on first start. Inside the Docker network it is reachable at `hdfs://namenode:8020`. Only the web UI is published, at `<host>:9870`. Flink finalizes a Parquet file per subtask at every 60 s checkpoint (about 19,000 small files a day on prod), so the Airflow DAG `spark_batch` compacts the finished hours into one file per partition every day (`spark-compact-hdfs`, below).
- **Cassandra** 5.0.9 (single node; 512 MB heap by default, 4 GB on stage, `CASSANDRA_MAX_HEAP`) for the serving layer, published at `<host>:9042` without authentication, with the keyspace `cran_analytics` (SimpleStrategy, RF 1). `deploy/cassandra_init.sh` creates the `batch_*` tables of the Spark jobs (`batch_package_daily_downloads`, `batch_location_daily_downloads`, `batch_network_daily_downloads`, `batch_top_packages`, `batch_package_version_daily`, `batch_mirror_daily_requests`, `batch_mirror_hourly`, `batch_data_quality`, `batch_release_lag`); the four `rt_*` Flink jobs of the speed layer (profile `speed`, [deploy/README.md](deploy/README.md), "Speed layer jobs") fill the `rt_*` tables, among them the temporal join of downloads with GitHub releases. The live counts are approximate: after a restart of the ingest jobs they can include records twice (at least once), while the `batch_*` tables are computed from HDFS.

- **Flink** 1.20.3 with PyFlink (1 JobManager and 1 TaskManager in dev; 2 TaskManagers, `taskmanager` and `taskmanager2`, on stage/prod via the `ha` profile, or on dev with `COMPOSE_PROFILES=ha` when a new job needs slots; 7 slots and `FLINK_TM_PROCESS_SIZE` per TaskManager, 3 GB by default and 5 GB on prod; the three ingest jobs take 3 slots on dev, where the two CRAN jobs run at parallelism 1, and 7 on stage/prod, where they run at 3, one subtask per topic partition: `FLINK_CRAN_PARALLELISM`; the four speed layer jobs take one slot each), UI at `<host>:8081`. Every job runs in its own container, which submits it through `src/pyflink/submit.py`: jobs are named after their script, and on every start the container first cancels the copy of its job that an earlier container left running, so a restart or a recreated container never leaves two copies (unit tests: `python -m pytest src/pyflink/test_submit.py`, needs `pytest` only; how to change a job: [deploy/README.md](deploy/README.md), "Flink jobs"). `flink-cran-logs-job` (`src/pyflink/cran_logs_ingest.py`) reads `cran_mirror_logs` and writes: every raw line as text to `hdfs://namenode:8020/data/raw/cran_mirror_logs/dt=YYYY-MM-DD/hr=HH` (by arrival time); every parsed and valid record to the `cran_mirror_logs_clean` topic (Avro, wire format of the Confluent registry) and as Parquet to `/data/clean/cran_mirror_logs/dt=…/hr=…` (by event time); and every rejected line, with a `reject_reason`, as Parquet to `/data/raw/cran_mirror_logs_bad`. A line is rejected when it does not parse (`unparseable`), the status or method is outside the schema (`invalid_status`, `invalid_method`), or the event time is more than 5 minutes after (`future_timestamp`) or more than 7 days before (`stale_timestamp`) the Kafka arrival time (`MAX_FUTURE_SKEW_S` and `MAX_AGE_DAYS`). Files are finalized on checkpoint (every 60 s). `flink-cran-package-downloads-job` (`src/pyflink/cran_package_downloads.py`) reads `cran_mirror_logs_clean` and writes `cran_mirror_package_downloads` (keyed by `package_name`, so all downloads of a package go to the same partition) and the same records as Parquet to `/data/clean/cran_mirror_package_downloads/dt=…/hr=…` (by event time): only requests for a package file (`<name>_<version>.tar.gz|tgz|zip`) are kept, with `package_name`, `package_version`, `artifact_type` (`tar.gz`, `tgz`, `zip`) and `target_system` (`windows` for `/bin/windows` zips, `macos` for `/bin/macosx` tgz, `source` for `.tar.gz` under `/src/contrib` or `/contrib/main`, which are platform independent) extracted from the path. The path, protocol and byte count are dropped, and the status becomes `outcome`: `SUCCESS` below 400, otherwise `FAILURE`. The job fails and restarts until the topic exists, so run `deploy/init.sh` after the first start. `flink-github-events-job` (`src/pyflink/github_events_ingest.py`, profile `github`, parallelism 1) reads `github_repo_updates` and writes: every raw record as text to `/data/raw/github_repo_updates/dt=…/hr=…` (by arrival time); every valid record, with repeated `event.id`s dropped (ids are remembered for `DEDUP_TTL_H`, 48 h; the Kafka sink is at least once, so a job restart can still repeat a record), to the `github_repo_updates_clean` topic (Avro, keyed by `repo_name`) and as Parquet to `/data/clean/github_repo_updates/dt=…/hr=…` (by event time, GitHub's `created_at`); and every rejected record, with a `reject_reason` (`unparseable`, `invalid_timestamp`, `invalid_track`, `stale_timestamp`, `missing_field`; a record is stale when `created_at` is more than `MAX_AGE_DAYS`, 7, before its Kafka arrival time, which drops most of the 90 days of history that the poller's first poll of a timeline returns), as Parquet to `/data/raw/github_repo_updates_bad`. The job also copies the watch-list rows from `github_repo_list` as text to `/data/raw/github_repo_list`.
- **Spark** 3.5.8 with PySpark, a standalone cluster for the batch layer (image `src/spark/Dockerfile`, shared settings in `src/spark/spark-defaults.conf`). `spark-master` has its UI at `<host>:8090`, which also proxies the worker and application UIs, so the whole cluster can be browsed through that one port. Dev runs one worker, `spark-worker1`, offering 1 core and 1 GB to executors; the `ha` profile adds `spark-worker2` and `spark-worker3`, and stage/prod give each worker 2 cores and 2 GB (`SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY`). An executor takes 1 core and 1 GB, so a dev worker runs one executor and a stage/prod worker two. An application takes every free core, so applications run one after another. Standalone Spark has no cluster deploy mode for Python, so every job is its own container (profile `spark-jobs`) that runs `spark-submit`, which is the driver, and exits when the job is done; the executors run on the workers. The cluster keeps no state of its own: event logs go to `hdfs://namenode:8020/spark/event-logs`, where the history server (`spark-history`, `<host>:18080`) reads them, and driver logs to `/spark/driver-logs`; both are deleted after 30 days. Executor logs stay in the worker containers (deleted 7 days after the application ends), because standalone Spark cannot ship them. Driver and executors run the same image, so a job can import only what it carries: the Cassandra connector (DataStax 3.5.1, which does not support Spark 4; the reason the cluster is on 3.5), numpy, pandas, pyarrow, scikit-learn, skops and the MLflow client (`mlflow-skinny`). `spark-package-daily-downloads` (`src/spark/jobs/package_daily_downloads.py`) reads the Parquet of `/data/clean/cran_mirror_package_downloads` and computes per package and day (UTC) the downloads (successful GET requests), the failed requests, the distinct client IPs of the downloads and the downloads per target system. It writes them to the Cassandra table `cran_analytics.batch_package_daily_downloads` (key `package_name`, newest `day` first) and as Parquet to `/data/batch/package_daily_downloads/dt=…`, and one row per day over all packages to `batch_daily_downloads` (and `/data/batch/daily_downloads`), with the distinct client IPs of the day. Every run recomputes all days, so a run is idempotent and corrects a day that was still filling up at the previous one; files that Flink has not finalized yet are skipped. Its last log line names the workers whose executors took part. Run it with:

  ```sh
  docker compose --profile spark-jobs run --rm spark-package-daily-downloads
  docker compose exec cassandra cqlsh -e "SELECT * FROM cran_analytics.batch_package_daily_downloads LIMIT 10"
  ```

  `spark-geo-daily-downloads` (`src/spark/jobs/geo_daily_downloads.py`) geolocates the clients: it looks up every distinct client IP of `/data/clean/cran_mirror_package_downloads` in the newest GeoIP snapshot (DB-IP Lite city and ASN files, loaded monthly by the DAG `geoip_refresh`) and writes downloads, unique IPs and failed requests per day to `batch_location_daily_downloads` (per country, region and city, with the city's coordinates) and `batch_network_daily_downloads` (per autonomous system, e.g. a consumer ISP vs a cloud provider), and as Parquet to `/data/batch/{location,network}_daily_downloads/dt=YYYY-MM-DD`. The definitions match `batch_package_daily_downloads`, so a day's downloads add up to the same total in all three views. Unknown locations are country `ZZ`, region and city `''`, ASN 0. Every run recomputes all days with one snapshot (column `geoip_db`; pin one with `-e GEOIP_MONTH=YYYY-MM`) and truncates both tables right before writing them, so rows under keys that an older snapshot produced do not linger. The lookup code (`src/spark/jobs/geoip.py`, tests: `cd src/spark && python -m pytest`) and the `.mmdb` files reach the executors through `addPyFile` and `addFile` (straight from HDFS). GeoIP enrichment lives only in the batch layer: the clean topics and the Flink jobs keep the raw `ip`. The daily unique IPs cannot be added up over a period (an address counts once per day); `src/spark/jobs/network_clients.py`, run by hand, prints the distinct IPs per network over a whole period.

  ```sh
  docker compose --profile spark-jobs run --rm spark-geo-daily-downloads
  docker compose exec cassandra cqlsh -e "SELECT country_iso, sum(downloads) AS downloads FROM cran_analytics.batch_location_daily_downloads WHERE day = '2026-12-06' GROUP BY country_iso"
  ```

  Three more jobs fill the tables of the dashboard (`src/spark/jobs/batch_common.py` holds their shared writer). Like the views above they recompute every day on each run, upsert into Cassandra and write Parquet to `/data/batch/<view>/dt=…`. `spark-package-aggregates` (`package_aggregates.py`) writes `batch_top_packages`: one row per package downloaded in the last 90 days, with downloads, distinct client IPs and rank for the windows of the last 1, 7, 30 and 90 days ending on `as_of`, the newest complete UTC day (yesterday, or the last day with data if older; pin it with `-e AS_OF=YYYY-MM-DD`). Each run adds or overwrites the partition of its `as_of`, so the newest partition (`SELECT DISTINCT as_of`) is the current ranking and older ones are kept. It also writes `batch_package_version_daily` (downloads and unique IPs per package, day and version). `spark-mirror-aggregates` (`mirror_aggregates.py`) reads `/data/clean/cran_mirror_logs` (by event time) and writes `batch_mirror_daily_requests` (per day, status class 1xx/2xx/3xx/404/Other 4xx/5xx and request type package file, archive, index, R itself, web page, other: requests, bytes, unique IPs) and `batch_mirror_hourly` (per day and UTC hour: requests, downloads, bytes, unique IPs, requests with status 400 or above); downloads are the same as in `batch_package_daily_downloads`. `spark-data-quality` (`data_quality.py`) counts the records in `/data/raw/*_bad` per arrival day, source and `reject_reason` into `batch_data_quality`, and the records of the clean zones under the reason `accepted` (CRAN by `arrival_ts`, GitHub by `fetched_ts`), so a page can show the rejected share. `spark-release-lag` (`release_lag.py`) fills `batch_release_lag`, the release-to-download lag of business case C: for every release of a package on GitHub (a `ReleaseEvent` or a tag creation of a watch-listed repository; `cran/*` repositories are CRAN's own publications and kept apart as source `cran`, the others are `upstream`) it takes the hourly downloads of the same version, with the tag's version number compared like R does (`v1.2-3` is `1.2.3`), over the next `LAG_HORIZON_DAYS` days (14) and reports the peak hour, the lag from the release to it, and the downloads of the first 7 days. A release is reported once the whole horizon has been observed and the version had at least `LAG_MIN_DOWNLOADS` downloads (10) in it, so a version that CRAN accepted later than the horizon is not measured and the newest releases appear after the horizon has passed. The Airflow DAG `spark_batch` runs all of them daily after the compaction. Tests of the transformations: `src/spark/tests/test_aggregates.py` (needs PySpark; the command is in its docstring).

  ```sh
  docker compose --profile spark-jobs run --rm spark-package-aggregates
  docker compose --profile spark-jobs run --rm spark-mirror-aggregates
  docker compose --profile spark-jobs run --rm spark-data-quality
  docker compose --profile spark-jobs run --rm spark-release-lag
  ```

  `spark-compact-hdfs` (`src/spark/jobs/compact_hdfs.py`) merges the small files the Flink jobs write. Flink finalizes one file per subtask and hour partition at every checkpoint, up to 180 an hour per CRAN sink and about 19,000 a day on prod, and every file and block costs NameNode memory. In all 8 Flink zones (raw text, raw `*_bad` Parquet, clean Parquet) the job merges the finalized files of each hour partition that ended at least 2 hours ago (`COMPACT_MIN_AGE_HOURS`) into one file, `compacted-<run>-0.snappy.parquet` or `compacted-<run>-0.txt`, in the same `dt=…/hr=…` directory, so readers need no change. Parquet is rewritten by Spark with the same columns and physical types, and nothing is replaced unless the merged file holds the same rows. Raw text is joined end to end, so every line stays byte for byte as Flink wrote it. Flink's in-progress files (leading dot) are never touched. Files that arrive in an hour after it was merged (late events, a job catching up) are merged on the next run. The swap is journaled in `/data/.compaction`, so a killed run is finished by the next one, and a lock file there keeps two runs apart. Don't run Spark jobs that read these zones during a compaction: during a partition's swap they can count rows twice. The Airflow DAG `spark_batch` runs it daily at 02:00 UTC, then the batch jobs above, through the service `spark-runner` (`src/spark/jobs/job_runner.py`, which runs the driver with the executors' Python) (code in `src/spark/jobs/compaction.py`, tests: `cd src/spark && python -m pytest`; an integration test on a copy of the dev data, including a run killed mid-swap: `tests/compaction/run_test.sh`):

  ```sh
  docker compose --profile spark-jobs run --rm -e COMPACT_DRY_RUN=1 spark-compact-hdfs   # what it would merge
  docker compose --profile spark-jobs run --rm spark-compact-hdfs
  ```

  `spark-heavy-clients-poc` (`src/spark/jobs/heavy_clients_poc.py`) tests whether a model detects heavy clients (sustained traffic: at least 10 requests in at least 3 different 5-min windows of a session's first hour) better than the best single-feature rule. Session, label and feature definitions are in `src/spark/jobs/heavy_clients.py` (tests: `cd src/spark && python -m pytest`). It trains on 21 days, validates on 7, and logs the verdict to MLflow (`heavy-clients-poc`): `pass` when the model beats the rule by at least 0.02 PR-AUC with 95% confidence. Controls: `SPLIT=source_session`, `POC_CONTROL=shuffle|planted`, `SEEDS`. `dev-spark-backfill-cran-logs` loads history into HDFS, bypassing Flink; by default it builds a synthetic dev history from `example_data/cran_logs_1h.txt`, which only tests the pipeline:

  ```sh
  docker compose --profile spark-jobs run --rm dev-spark-backfill-cran-logs
  docker compose --profile spark-jobs run --rm     -e HEAVY_CLIENTS_SOURCE=hdfs://namenode:8020/data/dev/clean/cran_mirror_logs spark-heavy-clients-poc
  ```

- **Airflow** 3.4.0 for the batch layer, UI and REST API at `<host>:8080` (dev login `airflow` / `airflow`). One container, `airflow`, runs the api-server, the scheduler (which also runs the tasks, LocalExecutor), the DAG processor and the triggerer; if one of them dies the container exits and Docker restarts it. On every start it migrates the metadata database and creates the admin user (both idempotent). The database is a separate Postgres 16 (`airflow-postgres`, not published). DAGs live in `src/airflow/dags`, mounted read-only; new files show up within a minute and new DAGs start paused. Task logs are written to HDFS under `/airflow/logs/dag_id=…/run_id=…/task_id=…/attempt=N.log` when a task finishes, read from there by the UI, and deleted from the container, which therefore keeps no state; the colons of the run ID become dashes in the path, because HDFS does not allow `:`. Only the log of a task that is still running is served from the container, and the DAG processor's parse logs stay inside the container (Airflow cannot upload them). The image (`src/airflow/Dockerfile`, about 0.9 GB) is Airflow's slim image plus the `hdfs` (WebHDFS) and `confluent-kafka` clients and the HDFS provider for the logs, with versions pinned by Airflow's constraints file, and the poller's `gh_poller` package (copied from `poller/`, the build context `poller`). DAGs reach HDFS through the `webhdfs_default` connection (`webhdfs://airflow@namenode:9870`, also used for the logs; for example `WebHDFSHook().get_conn()`) and Kafka through `KAFKA_BOOTSTRAP_SERVERS` (`kafka:19092`), like the Flink jobs. The DAG `stack_connectivity_check` (manual trigger only) writes, reads and deletes a file in HDFS and lists the Kafka topics, to check the wiring after a deploy:

  ```sh
  docker compose exec airflow airflow dags trigger stack_connectivity_check
  ```

  The DAG `github_watchlist` (`src/airflow/dags/github_watchlist.py`, daily at 04:00 UTC, unpaused by `deploy/start_github.sh`) refreshes the GitHub poller's watch-list. `land_crantogit` downloads `crantogit.csv` unchanged to `/data/raw/crantogit/dt=YYYY-MM-DD/crantogit.csv` (a retry or a second run on the same day reuses it); `build_watchlist` builds the watch-list from it with the poller's own code and publishes it to `github_repo_list`, one message per row, each carrying `built_at` and `rows_in_snapshot`, so a reader can tell a complete snapshot from one whose publishing failed. The account types it looks up (`GET /users/{owner}`; about 2,800 requests for a full list without cache) are cached in `/data/ref/github_account_types/account_types.csv`. The build uses the poller's token: it stops while fewer than 1,000 requests of the hourly quota are left, and the next try (3 tries, an hour apart) continues from the cache. A list with more than 10% fewer rows than the newest snapshot is not published (the task fails); check the landed file, then run it anyway:

  ```sh
  docker compose exec airflow airflow dags trigger github_watchlist --conf '{"force": true}'
  ```

  The token reaches Airflow as the Variable `github_token` (environment variable `AIRFLOW_VAR_GITHUB_TOKEN`, never stored in the database), from `GITHUB_TOKEN` in the shell or in `poller/.env`, which the `airflow` service also reads (with the build settings of [poller/README.md](poller/README.md)); it is read when the container is created.

  The DAG `geoip_refresh` (`src/airflow/dags/geoip_refresh.py`, monthly on the 2nd at 05:00 UTC, unpaused at creation since it needs no secret, so it runs once right after a deploy) downloads the DB-IP Lite city and ASN databases of the month and stores them unpacked as `/data/ref/geoip/dbip-{city,asn}-lite/month=YYYY-MM/dbip-{city,asn}-lite.mmdb`. A file already in HDFS is not downloaded again; older months are kept. If the month's file is not published yet the task retries every 6 hours while the jobs keep using the previous month. `DBIP_URL_TEMPLATE` replaces the download URL (`{edition}`, `{month}`; a local path works too). Both DAGs use the WebHDFS helpers in `src/airflow/dags/webhdfs_io.py`.

  ```sh
  docker compose exec airflow airflow dags trigger geoip_refresh
  docker compose exec namenode hdfs dfs -ls -R /data/ref/geoip
  ```

  GeoIP data: IP Geolocation by [DB-IP](https://db-ip.com), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

- **MLflow** 3.18.0 (`src/mlflow/Dockerfile`), tracking server and model registry, UI at `<host>:5000`. Metadata in Postgres (`mlflow-postgres`, not published), artifacts in `MLFLOW_ARTIFACTS_DIR`, uploaded and downloaded through the server. Jobs use `MLFLOW_TRACKING_URI=http://mlflow:5000`. Allowed Host headers: `mlflow:5000`, `localhost`, `127.0.0.1`, `<BIND_ADDRESS>:5000`. The `mlflow-skinny` client in the Spark image must match the server version. After a deploy, check the wiring with `spark-mlflow-check` (`src/spark/jobs/mlflow_check.py`):

  ```sh
  curl localhost:5000/health
  docker compose --profile spark-jobs run --rm spark-mlflow-check
  ```

- **Dashboard** (`src/streamlit/`, service `dashboard`), Streamlit at `<host>:8501` (under `/main/dashboard` or `/stage/dashboard` on the VMs, `DASHBOARD_BASE_PATH`), published behind a login as `https://bigcran.mi2.ai/main/dashboard` and `/stage/dashboard` ([deploy/README.md](deploy/README.md), "Public addresses"). Five pages: overview, real-time demand, geography and networks, mirror health, version adoption. It reads only Cassandra (`cran_analytics`), keeps no state, and an element whose table does not exist yet says which task fills it. Without Cassandra, or with `DASHBOARD_SOURCE=sample`, it runs on `example_data/cran_logs_1h.txt` and marks the synthesised parts as demo. Tables and settings: [src/streamlit/README.md](src/streamlit/README.md). Tests: `cd src/streamlit && python -m pytest`.

- **GitHub poller** (`poller/`, Compose service `github-poller`, profile `github`) polls the GitHub Events API: the timelines of repositories behind CRAN packages (the watch-list) and, only with `GLOBAL_TRACK_ENABLED=true`, the global public feed. It polls the newest complete watch-list in `github_repo_list`, published by the DAG `github_watchlist`: on start it reads the whole topic, and then checks it every minute for a newer build; until there is one it waits. Every new event goes once, as JSON, to the topic `github_repo_updates`, keyed by the repository name (`owner/repo`); the value is `{"fetched_at", "track", "endpoint", "packages", "event"}` with the raw GitHub event in `event`. Delivery is at least once, so consumers deduplicate on `event.id`. The service needs `GITHUB_TOKEN` in the shell or in `poller/.env` (copy `poller/.env.example`; the shell wins); its state (ETags, seen event ids) lives in `POLLER_DATA_DIR`. Details: [poller/README.md](poller/README.md). Events of the `cran` organisation (`repo_name` starting with `cran/`) are CRAN's own publication mirror, pushed after a version is accepted by CRAN, so they are not upstream releases and must not be mixed with them in release analyses.

The Hadoop image is published only for amd64, so on Apple Silicon it runs under emulation.

**Dev** (nothing generates data until you ask; each step is idempotent):

```sh
deploy/up.sh             # 1. the structure: containers, topics, schemas, HDFS dirs, keyspace and tables
deploy/dev_start_logs.sh # 2. the fake log generator, about 4 events/s to the `cran_mirror_logs` topic
deploy/start_github.sh   # 3. the watch-list DAG, the GitHub poller and its Flink job (needs GITHUB_TOKEN)
```

All three pass extra arguments to `docker compose`, so stage/prod use `--env-file deploy/prod.env` as below.

To wipe the dev environment (containers and all Kafka, HDFS, Cassandra, Airflow and MLflow data), run `deploy/dev_clean.sh` (`-y` skips the prompt, `--images` also removes the built images). It only touches the dev named volumes, never the stage/prod directories.

**Stage/prod** step by step, from a fresh VM (Docker, disks, secrets, start, checks, Filebeat on the mirror): [deploy/README.md](deploy/README.md). Needs Docker Engine with Compose 2.24 or newer (`env_file` with `required: false`). Summary of the layout (data on two disks: the SSD, `SSD_DIR=/var/lib/bigdata`, holds Kafka, Cassandra, the HDFS NameNode metadata and the Airflow and MLflow Postgres databases; the HDD, `HDD_DIR=/srv/bigdata`, holds the HDFS DataNode blocks, the MLflow artifacts and the poller state; both are set in `deploy/<env>.env`. Kafka, Hadoop and MLflow run as uid 1000, Cassandra as uid 999; the Postgres of the Airflow and MLflow metadata databases sets the owner of its directory itself, and Airflow's logs go to HDFS):

```sh
sudo mkdir -p /var/lib/bigdata/kafka /var/lib/bigdata/kafka2 /var/lib/bigdata/kafka3 /var/lib/bigdata/airflow/postgres /var/lib/bigdata/mlflow/postgres /var/lib/bigdata/cassandra /var/lib/bigdata/hdfs/namenode   # SSD
sudo mkdir -p /srv/bigdata/hdfs/datanode{1,2,3} /srv/bigdata/mlflow/artifacts   # HDD
sudo chown -R 1000:1000 /var/lib/bigdata/kafka /var/lib/bigdata/kafka2 /var/lib/bigdata/kafka3 /var/lib/bigdata/hdfs /srv/bigdata/hdfs /srv/bigdata/mlflow/artifacts
sudo chown -R 999:999 /var/lib/bigdata/cassandra
docker compose --env-file deploy/prod.env --env-file deploy/prod.secrets.env up -d    # or deploy/stage.*
deploy/init.sh --env-file deploy/prod.env
```

The Airflow and MLflow passwords and key in `docker-compose.yml` default to dev values. On stage/prod, put real ones in `deploy/prod.secrets.env` (or `stage.secrets.env`), which git ignores, and pass it as a second `--env-file` to every `up`:

```sh
cat > deploy/prod.secrets.env <<EOF
AIRFLOW_ADMIN_PASSWORD=$(openssl rand -hex 16)
AIRFLOW_DB_PASSWORD=$(openssl rand -hex 16)
AIRFLOW_FERNET_KEY=$(python3 -c 'import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())')
MLFLOW_DB_PASSWORD=$(openssl rand -hex 16)
EOF
```

Set them before the first start: Postgres takes `AIRFLOW_DB_PASSWORD` and `MLFLOW_DB_PASSWORD` only when it initializes its data directory, and connection passwords saved in the UI become unreadable if `AIRFLOW_FERNET_KEY` changes later. The admin password is also set only when the user is first created; change it afterwards in the UI.

Back up MLflow (database and artifacts):

```sh
docker compose --env-file deploy/prod.env exec -T mlflow-postgres pg_dump -U mlflow mlflow > mlflow-db-$(date +%F).sql
sudo tar czf mlflow-artifacts-$(date +%F).tgz -C /srv/bigdata/mlflow artifacts
```

GitHub watch-list, poller and its Flink job (need the topics and schemas from `deploy/init.sh`, and `poller/.env` with the token of the machine account; Airflow reads it when its container is created, so create the file before the `up` above or recreate `airflow` afterwards):

```sh
sudo mkdir -p /srv/bigdata/poller && sudo chown 1000:1000 /srv/bigdata/poller
deploy/start_github.sh --env-file deploy/prod.env   # unpauses and triggers github_watchlist, starts the poller and its Flink job
```

The first full build looks up about 2,800 accounts and so may need several tries of `build_watchlist` (an hour apart) while the poller uses most of the quota; the poller starts polling once the first build is published.

`deploy/init.sh` runs these scripts in order. Each one waits for its service, is safe to re-run, and passes any arguments through to `docker compose`:

- `deploy/kafka_init.sh` waits until as many brokers are up as the cluster's replication factor (1 in dev, 3 with `ha`), creates the Kafka topics (3 partitions) and the registry's `_schemas` topic with that factor, sets the retention of `github_repo_list` to 30 days, and warns about an existing topic whose replication factor differs (it does not change it).
- `deploy/schema_init.sh` waits for the schema registry and registers the Avro schemas in `schemas/`.
- `deploy/hdfs_init.sh` waits for HDFS to leave safe mode, then creates `/data/raw/{cran_mirror_logs,cran_mirror_logs_bad,github_repo_updates,github_repo_updates_bad,github_repo_list,crantogit}`, `/data/ref/github_account_types` for the account-type cache of the watch-list build, and `/data/clean/{cran_mirror_logs,cran_mirror_package_downloads,github_repo_updates}`, `/data/batch` for the Spark batch views, `/airflow/logs` for the Airflow task logs, and `/spark/event-logs` and `/spark/driver-logs` for Spark.
- `deploy/cassandra_init.sh` creates the `cran_analytics` keyspace and the batch view tables (`batch_package_daily_downloads`).

In dev the log generator starts before its topic exists and buffers events until `deploy/init.sh` creates it.

Useful checks: `deploy/inspect.sh` prints an overview of the running stack (HDFS datanodes and directory tree, Kafka topics with message counts, the Flink consumer group lag and Flink job state, the Spark workers and last applications, Airflow component health, DAGs and import errors, MLflow experiments and registered models). It is read-only and takes the same `--env-file` arguments as the init scripts. Individual commands:

```sh
docker compose exec namenode hdfs dfs -ls -R /data
docker compose exec cassandra cqlsh -e "describe keyspace cran_analytics"
docker compose exec airflow airflow dags list-import-errors
```

| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_DATA_DIR` | `kafka-data` volume | Kafka data path |
| `KAFKA2_DATA_DIR`, `KAFKA3_DATA_DIR` | `kafka2-data`, `kafka3-data` volumes | Data path of the second and third Kafka node (`ha` profile) |
| `KAFKA_QUORUM_VOTERS` | `1@kafka:9093` | KRaft controllers; `ha`: `1@kafka:9093,2@kafka2:9093,3@kafka3:9093` |
| `KAFKA_REPLICATION_FACTOR`, `KAFKA_MIN_ISR` | `1`, `1` | Replicas of every topic (also the internal ones) and replicas that must have a write before it is acknowledged; `ha`: `3`, `2` |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:19092` | Brokers for clients in Docker (Flink, Airflow, poller, registry); `ha`: all three, `kafka:19092,kafka2:19092,kafka3:19092` |
| `HDFS_NAMENODE_DIR` | `hdfs-namenode` volume | NameNode metadata path |
| `HDFS_DATANODE1_DIR` … `HDFS_DATANODE3_DIR` | `hdfs-datanode1`…`3` volumes | Block storage path of each DataNode |
| `CASSANDRA_DATA_DIR` | `cassandra-data` volume | Cassandra data path |
| `CASSANDRA_MAX_HEAP` | `512M` | Cassandra JVM max heap |
| `FLINK_CRAN_PARALLELISM` | `1` (stage/prod: `3`) | Parallelism of the two CRAN Flink jobs, so their slots and the files each of their HDFS sinks writes per checkpoint; at most 3, the topics' partitions |
| `SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY` | `1`, `1g` (stage/prod: `2`, `2g`) | Cores and memory each Spark worker offers to executors |
| `AIRFLOW_POSTGRES_DIR` | `airflow-postgres` volume | Airflow metadata database path |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | `airflow`, `airflow` | Airflow UI admin, created on first start |
| `AIRFLOW_DB_PASSWORD` | `airflow` | Password of the Airflow metadata database |
| `AIRFLOW_FERNET_KEY` | empty (no encryption) | Encryption key for connection passwords stored in the database |
| `MLFLOW_POSTGRES_DIR` | `mlflow-postgres` volume | MLflow metadata database path |
| `MLFLOW_ARTIFACTS_DIR` | `mlflow-artifacts` volume | MLflow artifact store path |
| `MLFLOW_DB_PASSWORD` | `mlflow` | Password of the MLflow metadata database |
| `BIND_ADDRESS` | `127.0.0.1` | Host interface for published ports (9092, 9042, 9870, 8081, 8085, 8080, 8090, 18080, 5000) |
| `KAFKA_EXTERNAL_HOST` | `localhost` | Host advertised to clients outside Docker |
| `POLLER_DATA_DIR` | `poller-data` volume | GitHub poller state and logs |
| `POLLER_WATCHLIST_MAX_OWNERS` | `100` (stage/prod: `0`) | Size of the watch-list built by the DAG `github_watchlist`: the tier-1 organisations plus this many other owners; `0` keeps all |
| `POLLER_WATCHLIST_PATH` | `/data/watchlist.csv` | Watch-list file inside the poller container, used only with `WATCHLIST_SOURCE=file` in `poller/.env` |
| `POLLER_EVENTS_JSONL` | `false` | Also write the events to daily JSONL files in `POLLER_DATA_DIR` |
