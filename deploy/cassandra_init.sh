#!/usr/bin/env bash
# Creates the Cassandra keyspace and the tables of the batch views. Idempotent; safe to re-run.
# Extra arguments are passed to `docker compose`, e.g.:
#   deploy/cassandra_init.sh --env-file deploy/prod.env
set -euo pipefail

cd "$(dirname "$0")/.."

KEYSPACE=cran_analytics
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

"${CQLSH[@]}" -e "describe keyspaces"
"${CQLSH[@]}" -e "SELECT table_name FROM system_schema.tables WHERE keyspace_name = '$KEYSPACE';"
