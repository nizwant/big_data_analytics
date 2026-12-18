"""Daily downloads per client location and network: the batch views batch_location_daily_downloads
and batch_network_daily_downloads.

Reads the package downloads that Flink writes as Parquet to HDFS
/data/clean/cran_mirror_package_downloads/dt=YYYY-MM-DD/hr=HH (src/pyflink/cran_package_downloads.py),
looks up each distinct client IP in the newest GeoIP snapshot in HDFS
/data/ref/geoip/dbip-{city,asn}-lite/month=YYYY-MM/ (loaded monthly by the Airflow DAG
geoip_refresh), and computes per day (UTC, the dt partition):

- location view, per country, region and city: downloads, unique_ips, failed_requests, plus the
  country name and the city's coordinates;
- network view, per autonomous system (ASN): downloads, unique_ips, failed_requests, plus the
  AS organization, which tells hosting and cloud traffic apart from consumer ISPs.

downloads, failed_requests and unique_ips mean the same as in batch_package_daily_downloads
(package_daily_downloads.py), so a day's downloads add up to the same total in all three views.
Unknown locations are country "ZZ", region and city "", ASN 0.

It writes both views to Cassandra (tables created by deploy/cassandra_init.sh) and as Parquet to
HDFS /data/batch/{location,network}_daily_downloads/dt=YYYY-MM-DD. Every run recomputes all days
with one snapshot, recorded in the column geoip_db. A newer snapshot can move an address to another
city or network, which would leave rows under the old keys behind, so the job truncates both tables
right before writing them: they are empty for the few seconds of the write.

The lookups run on the executors, on the distinct client IPs only. The module geoip.py and the two
.mmdb files reach them through SparkContext.addPyFile and addFile (the files straight from HDFS).

Settings: GEOIP_MONTH=YYYY-MM pins a snapshot (default: the newest month with both files);
HDFS_ROOT, GEOIP_ROOT and CASSANDRA_KEYSPACE as in the other jobs.

Run it with: docker compose --profile spark-jobs run --rm spark-geo-daily-downloads
"""

import os
import sys
from functools import partial

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

import geoip

HDFS_ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/data")
SOURCE_PATH = f"{HDFS_ROOT}/clean/cran_mirror_package_downloads"
GEOIP_ROOT = os.environ.get("GEOIP_ROOT", f"{HDFS_ROOT}/ref/geoip")
GEOIP_MONTH = os.environ.get("GEOIP_MONTH", "").strip()
KEYSPACE = os.environ.get("CASSANDRA_KEYSPACE", "cran_analytics")
EDITIONS = ("city", "asn")

# view name -> (Cassandra table, HDFS path, grouping keys besides dt, descriptive columns)
VIEWS = {
    "location": (
        "batch_location_daily_downloads",
        f"{HDFS_ROOT}/batch/location_daily_downloads",
        ["country_iso", "region", "city"],
        {"country_name": F.max, "latitude": F.avg, "longitude": F.avg},
    ),
    "network": (
        "batch_network_daily_downloads",
        f"{HDFS_ROOT}/batch/network_daily_downloads",
        ["asn"],
        {"as_org": F.max},
    ),
}

SOURCE_SCHEMA = StructType([
    StructField("ip", StringType()),
    StructField("http_method", StringType()),
    StructField("outcome", StringType()),
    StructField("dt", StringType()),
    StructField("hr", StringType()),
])

# Defaults for a client IP the lookup did not return (only if the source changed in between).
UNKNOWN = {"country_iso": geoip.UNKNOWN_COUNTRY, "region": "", "city": "", "asn": geoip.UNKNOWN_ASN}


def count_if(condition):
    return F.count(F.when(condition, True))


def snapshot_file(edition, month):
    return f"{GEOIP_ROOT}/dbip-{edition}-lite/month={month}/dbip-{edition}-lite.mmdb"


def stored_months(spark, edition):
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(snapshot_file(edition, "*"))
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    statuses = fs.globStatus(path) or []
    return {s.getPath().getParent().getName().removeprefix("month=") for s in statuses}


def choose_month(spark):
    """The snapshot month to use, or None (with a message on stderr) if there is none."""
    months = set.intersection(*(stored_months(spark, e) for e in EDITIONS))
    if GEOIP_MONTH:
        if GEOIP_MONTH in months:
            return GEOIP_MONTH
        print(f"GEOIP_MONTH={GEOIP_MONTH}: no city and ASN files in {GEOIP_ROOT} "
              f"(months with both: {sorted(months) or 'none'})", file=sys.stderr)
        return None
    if not months:
        print(f"no GeoIP snapshot in {GEOIP_ROOT}: run the Airflow DAG geoip_refresh first", file=sys.stderr)
        return None
    return max(months)


def enriched_requests(spark, month):
    sc = spark.sparkContext
    for edition in EDITIONS:
        sc.addFile(snapshot_file(edition, month))
    requests = (
        spark.read.schema(SOURCE_SCHEMA).parquet(SOURCE_PATH)
        .withColumn("client_ip", F.split("ip", "#").getItem(0))
    )
    lookup = partial(geoip.lookup_batches, city_file="dbip-city-lite.mmdb", asn_file="dbip-asn-lite.mmdb")
    geo = requests.select("client_ip").distinct().mapInPandas(lookup, schema=geoip.GEO_SCHEMA)
    return requests.join(geo, "client_ip", "left").fillna(UNKNOWN)


def daily_view(enriched, keys, descriptive, geoip_db):
    is_download = (F.col("outcome") == "SUCCESS") & (F.col("http_method") == "GET")
    return (
        enriched.groupBy("dt", *keys)
        .agg(
            *(agg(name).alias(name) for name, agg in descriptive.items()),
            count_if(is_download).alias("downloads"),
            count_if(F.col("outcome") == "FAILURE").alias("failed_requests"),
            # The raw ip, as in batch_package_daily_downloads.
            F.countDistinct(F.when(is_download, F.col("ip"))).alias("unique_ips"),
        )
        .withColumn("day", F.to_date("dt"))
        .withColumn("geoip_db", F.lit(geoip_db))
        .withColumn("computed_at", F.current_timestamp())
    )


def truncate(spark, table):
    """TRUNCATE through the Cassandra connector's own session (its host and timeouts)."""
    jvm = spark._jvm
    connector = jvm.com.datastax.spark.connector.cql.CassandraConnector.apply(spark.sparkContext._jsc.sc().getConf())
    session = connector.openSession()
    try:
        session.execute(f"TRUNCATE {KEYSPACE}.{table}")
    finally:
        session.close()


def main():
    spark = SparkSession.builder.appName("geo_daily_downloads").getOrCreate()
    spark.sparkContext.addPyFile(geoip.__file__)
    # Through log4j rather than print, so the lines also reach the driver log in HDFS.
    log = spark._jvm.org.apache.logging.log4j.LogManager.getLogger("geo_daily_downloads")
    try:
        month = choose_month(spark)
        if month is None:
            return 1
        geoip_db = f"dbip-lite {month}"
        enriched = enriched_requests(spark, month)

        views = {}
        for name, (table, path, keys, descriptive) in VIEWS.items():
            daily = daily_view(enriched, keys, descriptive, geoip_db).cache()
            daily.count()  # computed before its table is truncated, so it stays empty only briefly
            views[name] = daily
            # One file per day.
            daily.drop("day").repartition("dt").write.mode("overwrite").partitionBy("dt").parquet(path)

        for name, (table, *_rest) in VIEWS.items():
            truncate(spark, table)
            (
                views[name].drop("dt")
                .write.format("org.apache.spark.sql.cassandra")
                .options(keyspace=KEYSPACE, table=table)
                .mode("append")
                .save()
            )

        location = views["location"]
        totals = location.agg(F.count(F.lit(1)), F.countDistinct("dt"), F.sum("downloads")).first()
        unknown = location.where(F.col("country_iso") == geoip.UNKNOWN_COUNTRY).agg(F.sum("downloads")).first()[0]
        networks = views["network"].count()
        downloads = totals[2] or 0
        log.info(
            f"{geoip_db}: wrote {totals[0]} location-days and {networks} network-days ({totals[1]} days, "
            f"{downloads} downloads, {100 * (unknown or 0) / max(downloads, 1):.1f}% from an unknown country) "
            f"to {KEYSPACE}.{VIEWS['location'][0]}, {KEYSPACE}.{VIEWS['network'][0]} and {HDFS_ROOT}/batch"
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
