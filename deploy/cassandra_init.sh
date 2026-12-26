#!/usr/bin/env bash
# Creates the Cassandra keyspace and the tables of the batch views. Idempotent; safe to re-run.
# Extra arguments are passed to `docker compose`, e.g.:
#   deploy/cassandra_init.sh --env-file deploy/prod.env
# A second keyspace for replayed data (deploy/seed_dev_from_stage.sh): CASSANDRA_KEYSPACE=cran_analytics_replay deploy/cassandra_init.sh
set -euo pipefail

cd "$(dirname "$0")/.."

KEYSPACE=${CASSANDRA_KEYSPACE:-cran_analytics}
CQLSH=(docker compose "$@" exec -T cassandra cqlsh)

echo "Waiting for Cassandra..."
for _ in $(seq 60); do
  "${CQLSH[@]}" -e "describe keyspaces" >/dev/null 2>&1 && break
  sleep 5
done

"${CQLSH[@]}" -e "CREATE KEYSPACE IF NOT EXISTS $KEYSPACE
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};"

# Filled by the Spark job src/spark/jobs/package_daily_downloads.py; one partition per
# package, newest day first.
"${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.batch_package_daily_downloads (
  package_name text,
  day date,
  downloads bigint,
  failed_requests bigint,
  unique_ips bigint,
  source_downloads bigint,
  windows_downloads bigint,
  macos_downloads bigint,
  computed_at timestamp,
  PRIMARY KEY ((package_name), day)
) WITH CLUSTERING ORDER BY (day DESC);"

# Filled by the same job: one row per day over all packages, for the pages that show daily totals.
"${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.batch_daily_downloads (
  day date,
  downloads bigint,
  failed_requests bigint,
  unique_ips bigint,
  source_downloads bigint,
  windows_downloads bigint,
  macos_downloads bigint,
  active_packages bigint,
  computed_at timestamp,
  PRIMARY KEY (day)
);"

# Filled by the Spark job src/spark/jobs/geo_daily_downloads.py, which truncates and rewrites
# them on every run. One partition per day; unknown locations are country 'ZZ', region and
# city '', ASN 0. Country totals of a day:
#   SELECT country_iso, sum(downloads) FROM batch_location_daily_downloads
#   WHERE day = '2026-12-06' GROUP BY country_iso;
"${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.batch_location_daily_downloads (
  day date,
  country_iso text,
  region text,
  city text,
  country_name text,
  latitude double,
  longitude double,
  downloads bigint,
  unique_ips bigint,
  failed_requests bigint,
  geoip_db text,
  computed_at timestamp,
  PRIMARY KEY ((day), country_iso, region, city)
);"

"${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.batch_network_daily_downloads (
  day date,
  asn bigint,
  as_org text,
  downloads bigint,
  unique_ips bigint,
  failed_requests bigint,
  geoip_db text,
  computed_at timestamp,
  PRIMARY KEY ((day), asn)
);"

# Filled by the Spark job src/spark/jobs/package_aggregates.py: a ranking of the packages downloaded in the last
# 90 days, one snapshot (partition) per day as_of. Windows of 1, 7, 30 and 90 days end on as_of; a rank is empty
# when the package had no download in that window. Newest snapshot: SELECT DISTINCT as_of; top 20 of the last
# 30 days: read the partition and sort by rank_30d.
"${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.batch_top_packages (
  as_of date,
  package_name text,
  downloads_1d bigint,
  downloads_7d bigint,
  downloads_30d bigint,
  downloads_90d bigint,
  unique_ips_1d bigint,
  unique_ips_7d bigint,
  unique_ips_30d bigint,
  unique_ips_90d bigint,
  rank_1d int,
  rank_7d int,
  rank_30d int,
  rank_90d int,
  computed_at timestamp,
  PRIMARY KEY ((as_of), package_name)
);"

# Filled by package_aggregates.py: downloads per package, day and version, newest day first.
"${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.batch_package_version_daily (
  package_name text,
  day date,
  version text,
  downloads bigint,
  unique_ips bigint,
  computed_at timestamp,
  PRIMARY KEY ((package_name), day, version)
) WITH CLUSTERING ORDER BY (day DESC, version ASC);"

# Filled by the Spark job src/spark/jobs/mirror_aggregates.py. status_class: 1xx, 2xx, 3xx, 404, Other 4xx,
# 5xx. request_type: Package file, Archive, Index, R itself, Web page, Other.
"${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.batch_mirror_daily_requests (
  day date,
  status_class text,
  request_type text,
  requests bigint,
  bytes_sent bigint,
  unique_ips bigint,
  computed_at timestamp,
  PRIMARY KEY ((day), status_class, request_type)
);"

# Filled by mirror_aggregates.py; hour is the UTC hour of the day, 0 to 23.
"${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.batch_mirror_hourly (
  day date,
  hour int,
  requests bigint,
  downloads bigint,
  bytes_sent bigint,
  unique_ips bigint,
  failed_requests bigint,
  computed_at timestamp,
  PRIMARY KEY ((day), hour)
);"

# Filled by the Spark job src/spark/jobs/data_quality.py: records the Flink ingest jobs rejected, and the ones they accepted
# (reason "accepted"), per arrival day,
# source (cran_mirror_logs, github_repo_updates) and reject_reason. Only days with records have rows.
"${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.batch_data_quality (
  day date,
  source text,
  reason text,
  records bigint,
  computed_at timestamp,
  PRIMARY KEY ((day), source, reason)
);"

# Filled by the Spark job src/spark/jobs/release_lag.py: per release of a package on GitHub (source: upstream, or cran
# for CRAN's own mirror github.com/cran), the hour in which the downloads of that version peaked and the lag from the
# release to it. Only releases whose horizon has passed and that had enough downloads have rows.
"${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.batch_release_lag (
  package_name text,
  release_ts timestamp,
  tag text,
  source text,
  version text,
  repo_name text,
  peak_ts timestamp,
  peak_downloads bigint,
  lag_hours double,
  downloads_7d bigint,
  computed_at timestamp,
  PRIMARY KEY ((package_name), release_ts, tag, source)
) WITH CLUSTERING ORDER BY (release_ts DESC, tag ASC, source ASC);"

"${CQLSH[@]}" -e "describe keyspaces"
"${CQLSH[@]}" -e "SELECT table_name FROM system_schema.tables WHERE keyspace_name = '$KEYSPACE';"

# Speed layer (src/pyflink/rt_*.py), one table per query of the real-time view. TWCS, rows expire by TTL:
# 48 h, except the release tables (30 days).
rt_table() {  # rt_table <name> <columns and key> <ttl days> <compaction window: size unit> [clustering]
  "${CQLSH[@]}" -e "CREATE TABLE IF NOT EXISTS $KEYSPACE.$1 ($2)
    WITH ${5:+CLUSTERING ORDER BY ($5) AND} default_time_to_live = $(($3 * 86400))
    AND compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': ${4% *}, 'compaction_window_unit': '${4#* }'};"
}
rt_table rt_mirror_minute 'day date, minute timestamp, requests bigint, downloads bigint, bytes_sent bigint,
  errors_4xx bigint, errors_5xx bigint, unique_ips bigint, updated_at timestamp,
  PRIMARY KEY ((day), minute)' 2 '6 HOURS' 'minute DESC'
# For tables created before the column existed (2026-12-26); without it the minute job cannot start.
"${CQLSH[@]}" -e "ALTER TABLE $KEYSPACE.rt_mirror_minute ADD IF NOT EXISTS updated_at timestamp;"
rt_table rt_top_packages '"window" text, "rank" int, package_name text, downloads bigint, unique_ips bigint,
  updated_at timestamp, PRIMARY KEY (("window"), "rank")' 2 '6 HOURS'
rt_table rt_surge_alerts 'day date, detected_at timestamp, package_name text, window_count bigint,
  baseline double, factor double, release_tag text, hours_since_release int, release_checked_at timestamp,
  PRIMARY KEY ((day), detected_at, package_name)' 2 '6 HOURS' 'detected_at DESC, package_name ASC'
rt_table rt_github_releases 'day date, event_ts timestamp, repo_name text, event_type text, release_tag text,
  packages list<text>, PRIMARY KEY ((day), event_ts, repo_name)' 30 '1 DAYS' 'event_ts DESC, repo_name ASC'
rt_table rt_release_pulse 'day date, release_ts timestamp, package_name text, repo_name text, release_tag text,
  downloads_since bigint, unique_ips_since bigint, new_version_downloads bigint, updated_at timestamp,
  PRIMARY KEY ((day), release_ts, package_name)' 30 '1 DAYS' 'release_ts DESC, package_name ASC'
