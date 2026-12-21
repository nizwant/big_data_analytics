"""Release-to-download lag: the batch view batch_release_lag (business case C, backlog BL-C).

For every release of a package on GitHub, how long until the mirror's downloads of that version peak?

Reads the GitHub events that Flink writes as Parquet to HDFS /data/clean/github_repo_updates
(src/pyflink/github_events_ingest.py) and the package downloads in /data/clean/cran_mirror_package_downloads
(src/pyflink/cran_package_downloads.py; "downloads" as in batch_package_daily_downloads: successful GET requests).

Releases. A ReleaseEvent, or a CreateEvent of a tag, on a repository of the watch-list; `packages` names the
CRAN packages the repository holds (a monorepo gives one release per package). The event's own time (event_ts,
GitHub's created_at) is the release time. The source tells two kinds apart (poller/README.md):
- "upstream": the package's own repository. The lag includes CRAN's review of the version.
- "cran": github.com/cran/<package>, CRAN's publication mirror, pushed once a version is accepted. The lag
  is from CRAN's publication.
A release is matched with downloads by package and version. The version is the number at the end of the tag
(v1.2.3, 1.2-3, pkg-1.2.3), and "." and "-" are the same separator, as in R's package versions (1.2-3 is
1.2.3). Tags without one (nightly, daily) match nothing. The same version released twice by the same source
(a release and its tag, or an edited release) counts once, at the earliest time.

Lag. From the release time, the hourly downloads of that version over the next LAG_HORIZON_DAYS days (default
14). peak_ts is the hour with the most downloads (the earliest on a tie), lag_hours the time from the release
to the start of that hour (0 if the release is inside it), downloads_7d the downloads in the first 7 days. A
release is reported once the whole horizon has been observed (the newest download is at least that far after
the release) and the version had at least LAG_MIN_DOWNLOADS downloads in it (default 10), below which a peak
means nothing; so a version that CRAN accepted more than the horizon after the release is not reported, and
the newest releases appear only after the horizon has passed. Every run recomputes everything, so a release
enters the table when it qualifies and then stays the same.

batch_release_lag: ((package_name), release_ts, tag, source) -> version, repo_name, peak_ts, peak_downloads,
lag_hours, downloads_7d, computed_at; also Parquet in HDFS /data/batch/release_lag/dt=YYYY-MM-DD (the release's
day). The Cassandra rows are overwritten on every run (an insert with the same key is an update).

Run it with: docker compose --profile spark-jobs run --rm spark-release-lag
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType, StringType, StructField, StructType, TimestampType,
)

from batch_common import HDFS_ROOT, KEYSPACE, logger, write_view

GITHUB_PATH = f"{HDFS_ROOT}/clean/github_repo_updates"
DOWNLOADS_PATH = f"{HDFS_ROOT}/clean/cran_mirror_package_downloads"
TARGET = ("batch_release_lag", f"{HDFS_ROOT}/batch/release_lag")
TABLE_COLUMNS = ["package_name", "release_ts", "tag", "source", "version", "repo_name", "peak_ts", "peak_downloads",
                 "lag_hours", "downloads_7d", "computed_at"]

HORIZON_DAYS = int(os.environ.get("LAG_HORIZON_DAYS", "14"))
MIN_DOWNLOADS = int(os.environ.get("LAG_MIN_DOWNLOADS", "10"))

GITHUB_SCHEMA = StructType([
    StructField("event_type", StringType()),
    StructField("event_ts", TimestampType()),
    StructField("repo_name", StringType()),
    StructField("packages", ArrayType(StringType())),
    StructField("ref", StringType()),
    StructField("ref_type", StringType()),
    StructField("release_tag", StringType()),
])
DOWNLOADS_SCHEMA = StructType([
    StructField("package_name", StringType()),
    StructField("package_version", StringType()),
    StructField("http_method", StringType()),
    StructField("outcome", StringType()),
    StructField("dt", StringType()),
    StructField("hr", StringType()),
])

# The number at the end of a tag: v1.2.3, 1.2-3, pkg-v1.2.3 (Java regular expression).
VERSION_AT_END = r"(\d+(?:[.-]\d+)*)$"


def version_key(version):
    """Column expression: a version as a comparison key, with "-" as ".", as R compares versions."""
    return F.translate(version, "-", ".")


def releases(github_df):
    """One row per package, source and version: the earliest release event (see the module doc)."""
    tag = F.when(F.col("event_type") == "ReleaseEvent", F.col("release_tag")).otherwise(F.col("ref"))
    is_release = (F.col("event_type") == "ReleaseEvent") | (
        (F.col("event_type") == "CreateEvent") & (F.col("ref_type") == "tag")
    )
    events = (
        github_df.where(is_release)
        .withColumn("tag", tag)
        .withColumn("version_key", version_key(F.regexp_extract("tag", VERSION_AT_END, 1)))
        .where(F.col("version_key") != "")
        .withColumn("package_name", F.explode("packages"))
        .where(F.col("package_name").isNotNull() & (F.col("package_name") != ""))
        .withColumn("source", F.when(F.col("repo_name").startswith("cran/"), "cran").otherwise("upstream"))
    )
    # min over a struct compares its fields in order: the earliest event, and its own tag and repository.
    return (
        events.groupBy("package_name", "source", "version_key")
        .agg(F.min(F.struct("event_ts", "tag", "repo_name")).alias("first"))
        .select("package_name", "source", "version_key", F.col("first.event_ts").alias("release_ts"),
                F.col("first.tag").alias("tag"), F.col("first.repo_name").alias("repo_name"))
    )


def hourly_downloads(downloads_df):
    """Downloads per package, version and hour (hour_ts: the start of the hour, UTC)."""
    return (
        downloads_df.where((F.col("outcome") == "SUCCESS") & (F.col("http_method") == "GET"))
        .withColumn("hour_ts", F.to_timestamp(F.concat_ws(" ", F.col("dt"), F.concat(F.col("hr"), F.lit(":00:00")))))
        .groupBy("package_name", version_key("package_version").alias("version_key"), "hour_ts")
        .agg(F.count(F.lit(1)).alias("n"), F.max("package_version").alias("version"))
    )


def release_lag(releases_df, hourly_df, data_end, horizon_days=HORIZON_DAYS, min_downloads=MIN_DOWNLOADS):
    """The lag of every release whose horizon is fully observed (data_end: the end of the last hour with data)
    and that had at least min_downloads downloads in it."""
    release_hour = F.date_trunc("hour", F.col("release_ts"))
    horizon = F.make_interval(F.lit(0), F.lit(0), F.lit(0), F.lit(horizon_days))
    week = F.make_interval(F.lit(0), F.lit(0), F.lit(0), F.lit(7))
    observed = releases_df.where(F.col("release_ts") + horizon <= F.lit(data_end))
    joined = observed.join(hourly_df, ["package_name", "version_key"]).where(
        (F.col("hour_ts") >= release_hour) & (F.col("hour_ts") < release_hour + horizon)
    )
    return (
        joined.groupBy("package_name", "source", "version_key", "release_ts", "tag", "repo_name")
        .agg(
            F.max("version").alias("version"),
            F.sum("n").alias("downloads_horizon"),
            F.sum(F.when(F.col("hour_ts") < release_hour + week, F.col("n")).otherwise(0)).alias("downloads_7d"),
            # The most downloads, the earliest hour on a tie: the largest (n, -hour).
            F.max(F.struct("n", (-F.unix_timestamp("hour_ts")).alias("earlier"), "hour_ts")).alias("peak"),
        )
        .where(F.col("downloads_horizon") >= min_downloads)
        .select(
            "package_name", "release_ts", "tag", "source", "version", "repo_name",
            F.col("peak.hour_ts").alias("peak_ts"),
            F.col("peak.n").alias("peak_downloads"),
            F.greatest(F.lit(0.0), (F.unix_timestamp("peak.hour_ts") - F.unix_timestamp("release_ts")) / 3600)
            .alias("lag_hours"),
            F.col("downloads_7d"),
        )
        .withColumn("dt", F.date_format("release_ts", "yyyy-MM-dd"))
        .withColumn("day", F.to_date("release_ts"))
        .withColumn("computed_at", F.current_timestamp())
    )


def main():
    spark = SparkSession.builder.appName("release_lag").getOrCreate()
    log = logger(spark, "release_lag")
    try:
        github = spark.read.schema(GITHUB_SCHEMA).parquet(GITHUB_PATH)
        downloads = spark.read.schema(DOWNLOADS_SCHEMA).parquet(DOWNLOADS_PATH)
        newest = downloads.agg(F.max(F.concat_ws(" ", "dt", "hr"))).first()[0]
        if newest is None:
            print(f"no package downloads in {DOWNLOADS_PATH}", file=sys.stderr)
            return 1
        # The end of the newest hour with downloads.
        data_end = spark.sql(f"SELECT to_timestamp('{newest}:00:00') + INTERVAL 1 HOUR").first()[0]

        found = releases(github).cache()
        # Only the downloads of released versions: a few packages, so a broadcast join.
        hourly = hourly_downloads(downloads).join(
            F.broadcast(found.select("package_name", "version_key").distinct()), ["package_name", "version_key"]
        )
        lag = release_lag(found, hourly, data_end).cache()
        write_view(spark, lag, *TARGET, date_column="day", table_columns=TABLE_COLUMNS)

        by_source = ", ".join(f"{r[0]}: {r[1]}" for r in lag.groupBy("source").count().orderBy("source").collect())
        log.info(
            f"{found.count()} releases found, {lag.count()} with a lag ({by_source or 'none'}; horizon "
            f"{HORIZON_DAYS} days, at least {MIN_DOWNLOADS} downloads, downloads up to {data_end}) "
            f"to {KEYSPACE}.{TARGET[0]}"
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
