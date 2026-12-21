"""Package rankings and version mix: the batch views batch_top_packages and batch_package_version_daily.

Reads the package downloads that Flink writes as Parquet to HDFS
/data/clean/cran_mirror_package_downloads/dt=YYYY-MM-DD/hr=HH (src/pyflink/cran_package_downloads.py).
"downloads" and "unique_ips" mean the same as in batch_package_daily_downloads (package_daily_downloads.py):
successful GET requests for a package file, and the distinct client addresses among them.

- batch_top_packages: one row per package that was downloaded in the last 90 days, as of one day (as_of,
  the newest complete UTC day: yesterday, or the last day with data if that is older). For the windows of
  the last 1, 7, 30 and 90 days up to and including as_of it holds downloads_Nd, unique_ips_Nd (distinct
  addresses over the whole window, not the sum of daily counts) and rank_Nd (1 = most downloads, then most
  addresses, then name; empty when the package had no download in the window). One snapshot per run and
  day, so the partition of the newest as_of is the whole ranking, from which a page takes the top N or
  the share of the top 10 and top 100.
- batch_package_version_daily: downloads and unique_ips per package, day and version.

Every run recomputes everything: the Cassandra rows are overwritten (an insert with the same key is an
update) and the HDFS copies under /data/batch/{top_packages,package_version_daily}/dt=YYYY-MM-DD are
replaced. Snapshots of earlier days stay. Pin the snapshot day with AS_OF=YYYY-MM-DD.

Run it with: docker compose --profile spark-jobs run --rm spark-package-aggregates
"""

import os
import sys
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from batch_common import HDFS_ROOT, KEYSPACE, count_if, logger, write_view

SOURCE_PATH = f"{HDFS_ROOT}/clean/cran_mirror_package_downloads"
TOP_PACKAGES = ("batch_top_packages", f"{HDFS_ROOT}/batch/top_packages")
PACKAGE_VERSION_DAILY = ("batch_package_version_daily", f"{HDFS_ROOT}/batch/package_version_daily")
WINDOWS = (1, 7, 30, 90)

SOURCE_SCHEMA = StructType([
    StructField("ip", StringType()),
    StructField("http_method", StringType()),
    StructField("package_name", StringType()),
    StructField("package_version", StringType()),
    StructField("outcome", StringType()),
    StructField("dt", StringType()),
    StructField("hr", StringType()),
])


def snapshot_day(newest_dt, today=None, pinned=""):
    """The day the windows end on: pinned, else yesterday (UTC), else the newest day with data if older."""
    if pinned:
        return date.fromisoformat(pinned)
    today = today or datetime.now(timezone.utc).date()
    return min(today - timedelta(days=1), date.fromisoformat(newest_dt))


def downloads_from(df):
    """The downloads among the rows: successful GET requests."""
    return df.where((F.col("outcome") == "SUCCESS") & (F.col("http_method") == "GET"))


def top_packages(downloads_df, as_of):
    """One row per package with a download in the longest window; as_of is a datetime.date."""
    as_of_str = as_of.isoformat()
    in_window = {
        n: (F.col("dt") > (as_of - timedelta(days=n)).isoformat()) & (F.col("dt") <= as_of_str)
        for n in WINDOWS
    }
    # dt is YYYY-MM-DD, which sorts like the date, so the windows compare as strings.
    aggregates = []
    for n in WINDOWS:
        aggregates += [
            count_if(in_window[n]).alias(f"downloads_{n}d"),
            F.countDistinct(F.when(in_window[n], F.col("ip"))).alias(f"unique_ips_{n}d"),
        ]
    per_package = downloads_df.groupBy("package_name").agg(*aggregates).where(F.col(f"downloads_{WINDOWS[-1]}d") > 0)

    # One global ordering per window: a few thousand rows, so a single partition is fine.
    ranked = per_package
    for n in WINDOWS:
        order = Window.orderBy(F.desc(f"downloads_{n}d"), F.desc(f"unique_ips_{n}d"), F.col("package_name"))
        ranked = ranked.withColumn(
            f"rank_{n}d", F.when(F.col(f"downloads_{n}d") > 0, F.row_number().over(order)).cast("int")
        )
    return (
        ranked
        .withColumn("as_of", F.lit(as_of))
        .withColumn("dt", F.lit(as_of_str))
        .withColumn("computed_at", F.current_timestamp())
    )


def version_daily(downloads_df):
    return (
        downloads_df
        .groupBy("package_name", "dt", F.col("package_version").alias("version"))
        .agg(F.count(F.lit(1)).alias("downloads"), F.countDistinct("ip").alias("unique_ips"))
        .withColumn("day", F.to_date("dt"))
        .withColumn("computed_at", F.current_timestamp())
    )


def main():
    spark = SparkSession.builder.appName("package_aggregates").getOrCreate()
    log = logger(spark, "package_aggregates")
    try:
        dl = downloads_from(spark.read.schema(SOURCE_SCHEMA).parquet(SOURCE_PATH)).cache()
        newest = dl.agg(F.max("dt")).first()[0]
        if newest is None:
            print(f"no package downloads in {SOURCE_PATH}", file=sys.stderr)
            return 1
        as_of = snapshot_day(newest, pinned=os.environ.get("AS_OF", "").strip())

        top = top_packages(dl, as_of).cache()
        write_view(spark, top, *TOP_PACKAGES, date_column="as_of")
        versions = version_daily(dl).cache()
        write_view(spark, versions, *PACKAGE_VERSION_DAILY, date_column="day")

        totals = top.agg(F.count(F.lit(1)), F.sum("downloads_1d"), F.sum("downloads_30d")).first()
        n_versions = versions.count()
        log.info(
            f"as of {as_of}: wrote {totals[0]} packages ({totals[1] or 0} downloads on the day, {totals[2] or 0} in 30 days) "
            f"to {KEYSPACE}.{TOP_PACKAGES[0]} and {n_versions} package-version-days to {KEYSPACE}.{PACKAGE_VERSION_DAILY[0]}"
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
