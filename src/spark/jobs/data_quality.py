"""Rejected and accepted records per day: the batch view batch_data_quality.

The Flink ingest jobs write every record that fails parsing or validation, with the reason, as Parquet to
HDFS /data/raw/cran_mirror_logs_bad and /data/raw/github_repo_updates_bad (partitioned by arrival time,
dt=YYYY-MM-DD/hr=HH; src/pyflink/cran_logs_ingest.py and github_events_ingest.py). This job counts them,
per arrival day (UTC), source (cran_mirror_logs or github_repo_updates) and reject_reason, and adds the
records that passed, under the reason "accepted", so that a page can show the share rejected:

    batch_data_quality: ((day), source, reason) -> records

The accepted records are those of the clean zones /data/clean/cran_mirror_logs (by arrival_ts) and
/data/clean/github_repo_updates (by fetched_ts, the time the poller received the event: the clean GitHub
records have no arrival time). The CRAN count leaves out our own monitoring, which is valid but not kept in
the clean zone. A source with no clean zone has no accepted rows, and a zone that does not exist yet is
skipped. Duplicates that the GitHub job drops are neither rejected nor accepted and are not counted.

Every run recomputes all days, so it is idempotent: the Cassandra rows are overwritten (an insert with the
same key is an update) and the HDFS copy /data/batch/data_quality/dt=YYYY-MM-DD is replaced.

Run it with: docker compose --profile spark-jobs run --rm spark-data-quality
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from batch_common import HDFS_ROOT, KEYSPACE, logger, path_exists, write_view

SOURCES = {
    "cran_mirror_logs": f"{HDFS_ROOT}/raw/cran_mirror_logs_bad",
    "github_repo_updates": f"{HDFS_ROOT}/raw/github_repo_updates_bad",
}
TARGET = ("batch_data_quality", f"{HDFS_ROOT}/batch/data_quality")

ACCEPTED = "accepted"
# source -> (clean zone, its time column)
CLEAN = {
    "cran_mirror_logs": (f"{HDFS_ROOT}/clean/cran_mirror_logs", "arrival_ts"),
    "github_repo_updates": (f"{HDFS_ROOT}/clean/github_repo_updates", "fetched_ts"),
}

SOURCE_SCHEMA = StructType([
    StructField("reject_reason", StringType()),
    StructField("dt", StringType()),
    StructField("hr", StringType()),
])


def rejects(spark, source, path):
    return (
        spark.read.schema(SOURCE_SCHEMA).parquet(path)
        .groupBy("dt", F.col("reject_reason").alias("reason"))
        .agg(F.count(F.lit(1)).alias("records"))
        .withColumn("source", F.lit(source))
    )


def accepted(spark, source, path, time_column):
    schema = StructType([StructField(time_column, TimestampType())])
    return (
        spark.read.schema(schema).parquet(path)
        .groupBy(F.date_format(time_column, "yyyy-MM-dd").alias("dt"))
        .agg(F.count(F.lit(1)).alias("records"))
        .withColumn("reason", F.lit(ACCEPTED))
        .withColumn("source", F.lit(source))
    )


def main():
    spark = SparkSession.builder.appName("data_quality").getOrCreate()
    log = logger(spark, "data_quality")
    try:
        parts = []
        for source, path in SOURCES.items():
            if path_exists(spark, path):
                parts.append(rejects(spark, source, path))
            else:
                log.warn(f"{path} does not exist, skipped")
        for source, (path, time_column) in CLEAN.items():
            if path_exists(spark, path):
                parts.append(accepted(spark, source, path, time_column))
            else:
                log.warn(f"{path} does not exist, skipped")
        if not parts:
            return 1
        counts = parts[0]
        for part in parts[1:]:
            counts = counts.unionByName(part)
        counts = (
            counts.withColumn("day", F.to_date("dt")).withColumn("computed_at", F.current_timestamp()).cache()
        )
        write_view(spark, counts, *TARGET, date_column="day")
        is_accepted = F.col("reason") == ACCEPTED
        totals = counts.groupBy("source").agg(
            F.sum(F.when(is_accepted, F.col("records")).otherwise(0)),
            F.sum(F.when(~is_accepted, F.col("records")).otherwise(0)),
        ).collect()
        summary = ", ".join(f"{r[0]}: {r[2]} rejected, {r[1]} accepted" for r in sorted(totals)) or "no records"
        log.info(f"wrote {counts.count()} day-source-reason rows to {KEYSPACE}.{TARGET[0]} ({summary})")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
