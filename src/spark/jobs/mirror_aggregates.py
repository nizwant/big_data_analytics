"""Mirror load and errors: the batch views batch_mirror_daily_requests and batch_mirror_hourly.

Reads the validated requests that Flink writes as Parquet to HDFS
/data/clean/cran_mirror_logs (src/pyflink/cran_logs_ingest.py; our own monitoring excluded) and, for the
downloads, /data/clean/cran_mirror_package_downloads (src/pyflink/cran_package_downloads.py).

- batch_mirror_daily_requests, per UTC day, status class and request type: requests, bytes_sent and
  unique_ips (distinct client addresses). The status class is 1xx, 2xx, 3xx, 404, "Other 4xx" or 5xx.
  The request type is "Package file", "Archive" (a package file under Archive/, an older version),
  "Index" (PACKAGES files), "R itself" (R base installers and sources), "Web page" or "Other". Both
  are the same rules as in src/streamlit/data.py, which labels the sample hour.
- batch_mirror_hourly, per UTC day and hour: requests, bytes_sent, unique_ips and failed_requests (status
  400 or above, of any request: a wider count than failed_requests of batch_package_daily_downloads,
  which counts package files only), plus downloads (successful GET requests for a package file, as in
  batch_package_daily_downloads, so a day's downloads add up to the same total there). It is also the
  input of the load forecast.

The day and hour of a request are those of its event time (event_ts), not the partition it arrived in. The
two sources are combined by stacking their rows (not by a join) and counting per hour.

Every run recomputes all days, so it is idempotent: the Cassandra rows are overwritten (an insert with the
same key is an update) and the HDFS copies under /data/batch/{mirror_daily_requests,mirror_hourly}/dt=YYYY-MM-DD
are replaced. Files that Flink has not finalized yet are skipped.

Run it with: docker compose --profile spark-jobs run --rm spark-mirror-aggregates
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

from batch_common import HDFS_ROOT, KEYSPACE, logger, write_view

LOGS_PATH = f"{HDFS_ROOT}/clean/cran_mirror_logs"
DOWNLOADS_PATH = f"{HDFS_ROOT}/clean/cran_mirror_package_downloads"
DAILY_REQUESTS = ("batch_mirror_daily_requests", f"{HDFS_ROOT}/batch/mirror_daily_requests")
HOURLY = ("batch_mirror_hourly", f"{HDFS_ROOT}/batch/mirror_hourly")

LOGS_SCHEMA = StructType([
    StructField("event_ts", TimestampType()),
    StructField("ip", StringType()),
    StructField("path", StringType()),
    StructField("status", IntegerType()),
    StructField("bytes_sent", LongType()),
])
DOWNLOADS_SCHEMA = StructType([
    StructField("http_method", StringType()),
    StructField("outcome", StringType()),
    StructField("dt", StringType()),
    StructField("hr", StringType()),
])

# Java regular expressions (rlike searches, so the anchors are written out). The same patterns as
# PACKAGE_FILE, PACKAGE_INDEX and R_BASE in src/streamlit/data.py.
PACKAGE_FILE = r"^.*/([A-Za-z][A-Za-z0-9.]*)_([0-9][0-9.-]*)\.(tar\.gz|tgz|zip)$"
PACKAGE_INDEX = r"/PACKAGES(\.rds|\.gz)?$"
R_BASE = r"^/(bin/windows/base/|bin/macosx/.*\.pkg$|src/base/)"
WEB_SUFFIXES = (".html", ".htm", ".css", ".js", ".ico", ".png", ".svg", ".jpg", ".gif", ".pdf")


def request_type(path):
    """Column expression: the request type of a path column."""
    lower = F.lower(path)
    is_web = path.startswith("/web/") | (path == "/")
    for suffix in WEB_SUFFIXES:
        is_web = is_web | lower.endswith(suffix)
    return (
        F.when(path.rlike(PACKAGE_FILE), F.when(path.contains("/Archive/"), "Archive").otherwise("Package file"))
        .when(path.rlike(PACKAGE_INDEX), "Index")
        .when(path.rlike(R_BASE), "R itself")
        .when(is_web, "Web page")
        .otherwise("Other")
    )


def status_class(status):
    """Column expression: the status class of an HTTP status column."""
    return (
        F.when(status == 404, "404")
        .when(status >= 500, "5xx")
        .when(status >= 400, "Other 4xx")
        .otherwise(F.concat((status / 100).cast("int").cast("string"), F.lit("xx")))
    )


def requests(spark):
    return (
        spark.read.schema(LOGS_SCHEMA).parquet(LOGS_PATH)
        .withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
        .withColumn("hour", F.hour("event_ts"))
    )


def daily_requests(requests_df):
    return (
        requests_df
        .groupBy("dt", status_class(F.col("status")).alias("status_class"), request_type(F.col("path")).alias("request_type"))
        .agg(
            F.count(F.lit(1)).alias("requests"),
            F.sum("bytes_sent").alias("bytes_sent"),
            F.countDistinct("ip").alias("unique_ips"),
        )
        .withColumn("bytes_sent", F.coalesce("bytes_sent", F.lit(0)))
        .withColumn("day", F.to_date("dt"))
        .withColumn("computed_at", F.current_timestamp())
    )


def hourly(requests_df, downloads_df):
    """requests_df rows count as requests; downloads_df rows (successful GETs only) as downloads."""
    request_rows = requests_df.select(
        "dt", "hour", "ip",
        F.lit(1).alias("requests"),
        F.col("bytes_sent"),
        (F.col("status") >= 400).cast("int").alias("failed_requests"),
        F.lit(0).alias("downloads"),
    )
    download_rows = downloads_df.where((F.col("outcome") == "SUCCESS") & (F.col("http_method") == "GET")).select(
        "dt",
        F.col("hr").cast("int").alias("hour"),
        F.lit(None).cast("string").alias("ip"),
        F.lit(0).alias("requests"),
        F.lit(None).cast("long").alias("bytes_sent"),
        F.lit(0).alias("failed_requests"),
        F.lit(1).alias("downloads"),
    )
    return (
        request_rows.unionByName(download_rows)
        .groupBy("dt", "hour")
        .agg(
            F.sum("requests").alias("requests"),
            F.sum("downloads").alias("downloads"),
            F.coalesce(F.sum("bytes_sent"), F.lit(0)).alias("bytes_sent"),
            F.countDistinct("ip").alias("unique_ips"),
            F.sum("failed_requests").alias("failed_requests"),
        )
        .withColumn("day", F.to_date("dt"))
        .withColumn("computed_at", F.current_timestamp())
    )


def main():
    spark = SparkSession.builder.appName("mirror_aggregates").getOrCreate()
    log = logger(spark, "mirror_aggregates")
    try:
        reqs = requests(spark)
        daily = daily_requests(reqs).cache()
        write_view(spark, daily, *DAILY_REQUESTS, date_column="day")

        downloads_df = spark.read.schema(DOWNLOADS_SCHEMA).parquet(DOWNLOADS_PATH)
        per_hour = hourly(reqs, downloads_df).cache()
        write_view(spark, per_hour, *HOURLY, date_column="day")

        totals = per_hour.agg(
            F.count(F.lit(1)), F.countDistinct("dt"), F.sum("requests"), F.sum("downloads"), F.sum("bytes_sent")
        ).first()
        log.info(
            f"wrote {daily.count()} day-status-type rows to {KEYSPACE}.{DAILY_REQUESTS[0]} and {totals[0]} hours "
            f"({totals[1]} days, {totals[2]} requests, {totals[3]} downloads, {totals[4]} bytes) to {KEYSPACE}.{HOURLY[0]}"
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
