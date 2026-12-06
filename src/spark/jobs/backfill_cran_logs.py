"""Backfill of access logs as clean Parquet, bypassing Flink (which rejects records > 7 days old).

- Real logs: --input hdfs://...; replaces only the dt/hr partitions it writes.
- Dev (--replicate-days N): replays the sessions of a local sample into every hour of the
  last N days, with new client addresses per hour. Synthetic; never into the real clean zone.

Run (dev): docker compose --profile spark-jobs run --rm dev-spark-backfill-cran-logs
"""

import argparse
import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import heavy_clients

# Keep in sync with src/pyflink/cran_logs_ingest.py.
LINE_PATTERN = (
    r'^(\S+) \S+ \S+ \[(\d{2}/[A-Za-z]{3}/\d{4}:\d{2}:\d{2}:\d{2}) \+0000\] '
    r'"(\S+) (\S+) ([^"]+)" (\d{3}) (\d+|-)$'
)
ALLOWED_METHODS = ["GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH", "CONNECT", "TRACE"]
STATUS_MIN, STATUS_MAX = 100, 599
REAL_CLEAN_ZONE = "/data/clean/cran_mirror_logs"


def parse(lines):
    """Clean columns of the valid lines, and the number of rejected ones."""
    g = lambda i: F.regexp_extract("line", LINE_PATTERN, i)  # noqa: E731
    parsed = lines.select(
        g(1).alias("ip"),
        F.to_timestamp(g(2), "dd/MMM/yyyy:HH:mm:ss").alias("event_ts"),
        g(3).alias("http_method"),
        g(4).alias("path"),
        g(5).alias("protocol"),
        g(6).cast("int").alias("status"),
        F.when(g(7) != "-", g(7).cast("long")).alias("bytes_sent"),
    )
    valid = (
        (F.col("ip") != "")
        & F.col("event_ts").isNotNull()
        & F.col("status").between(STATUS_MIN, STATUS_MAX)
        & F.col("http_method").isin(ALLOWED_METHODS)
    )
    parsed = parsed.withColumn("valid", F.coalesce(valid, F.lit(False))).cache()
    rejected = parsed.where(~F.col("valid")).count()
    return parsed.where(F.col("valid")).drop("valid"), rejected


def replicate(spark, clean, days, keep, seed):
    """Synthetic history: the sample's sessions replayed into each hour of the last `days`."""
    rows = sorted(clean.collect(), key=lambda r: (r.ip, r.event_ts))
    sample_start = min(r.event_ts for r in rows).timestamp()
    session_of, i = [], 0
    while i < len(rows):
        j = i
        while j < len(rows) and rows[j].ip == rows[i].ip:
            j += 1
        times = [r.event_ts.timestamp() for r in rows[i:j]]
        starts = heavy_clients.split_sessions(times) + [len(times)]
        for k, (a, b) in enumerate(zip(starts, starts[1:])):
            session_of += [f"{rows[i].ip}/{k}"] * (b - a)
        i = j

    sample = spark.createDataFrame(
        [
            (r.ip, r.event_ts.timestamp() - sample_start, r.http_method, r.path, r.protocol,
             r.status, r.bytes_sent, s)
            for r, s in zip(rows, session_of)
        ],
        "ip string, offset_s double, http_method string, path string, protocol string, "
        "status int, bytes_sent long, session string",
    )
    end_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    first_hour = end_hour - timedelta(days=days)
    copies = spark.range(days * 24).select(
        F.col("id").alias("copy"),
        (F.lit(first_hour.timestamp()) + F.col("id") * 3600).alias("base_s"),
    )
    # Keep or drop whole sessions.
    kept = F.abs(F.hash("session", "copy", F.lit(seed))) % 10_000 < int(keep * 10_000)
    return (
        sample.crossJoin(copies)
        .where(kept)
        .select(
            F.concat_ws("#", "ip", F.col("copy").cast("string")).alias("ip"),
            F.timestamp_seconds(F.col("base_s") + F.col("offset_s")).alias("event_ts"),
            "http_method", "path", "protocol", "status", "bytes_sent",
        )
        .where(F.col("event_ts") < F.lit(end_hour + timedelta(hours=1)))
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--replicate-days", type=int, default=0)
    ap.add_argument("--keep", type=float, default=0.8)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    if args.replicate_days and args.output.rstrip("/").endswith(REAL_CLEAN_ZONE):
        sys.exit(f"refusing to write synthetic data into the real clean zone {args.output}")

    spark = (
        SparkSession.builder.appName("backfill_cran_logs")
        .config("spark.sql.sources.partitionOverwriteMode",
                "static" if args.replicate_days else "dynamic")
        .getOrCreate()
    )
    log = spark._jvm.org.apache.logging.log4j.LogManager.getLogger("backfill_cran_logs")

    if args.input.startswith("hdfs://"):
        lines = spark.read.text(args.input).withColumnRenamed("value", "line")
    else:
        with open(args.input, encoding="utf-8") as f:
            lines = spark.createDataFrame([(line.rstrip("\n"),) for line in f if line.strip()], "line string")

    clean, rejected = parse(lines)
    if args.replicate_days:
        clean = replicate(spark, clean, args.replicate_days, args.keep, args.seed)

    out = (
        clean.withColumn("arrival_ts", F.current_timestamp())
        .withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
        .withColumn("hr", F.date_format("event_ts", "HH"))
        .select("event_ts", "arrival_ts", "ip", "http_method", "path", "protocol", "status",
                "bytes_sent", "dt", "hr")
    )
    out.repartition("dt", "hr").write.mode("overwrite").partitionBy("dt", "hr").parquet(args.output)

    written = out.agg(F.count(F.lit(1)), F.min("event_ts"), F.max("event_ts")).first()
    log.info(
        f"Backfill to {args.output}: {written[0]} records from {written[1]} to {written[2]} UTC "
        f"(replicate_days={args.replicate_days}); {rejected} input lines rejected"
    )
    spark.stop()


if __name__ == "__main__":
    main()
