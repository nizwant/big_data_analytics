"""Distinct client addresses per network over a whole period. Run by hand, for the report.

batch_network_daily_downloads counts distinct addresses per day. Added up over a period they count an address once for
every day it was seen, so the number of clients of a network needs one count over all days. This job makes it from the
same requests, with the same definitions and GeoIP lookup as geo_daily_downloads.py, and prints CSV; it writes nothing.

- downloads: successful GET requests, as in the daily view;
- unique_ips: distinct addresses over the whole period;
- ip_days: distinct pairs of address and day, the sum of the daily view's unique_ips (a check of the two against each other).

The last row, "all networks", has its own distinct count over every address.

Settings: FROM_DAY and TO_DAY (YYYY-MM-DD, both included; default: all days), TOP_N (networks to print, default 15),
GEOIP_MONTH and HDFS_ROOT as in geo_daily_downloads.py. Name the days: today's data is still incomplete.

Run it with (not while the daily batch compacts the files, from 02:00 UTC):
  docker compose --profile spark-jobs run --rm --no-deps -e FROM_DAY=2026-12-06 -e TO_DAY=2026-12-20 \
    spark-geo-daily-downloads /opt/spark/bin/spark-submit /opt/jobs/network_clients.py
"""

import csv
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import geo_daily_downloads as geo
import geoip

COLUMNS = ["asn", "as_org", "downloads", "share", "unique_ips", "ip_days", "downloads_per_ip"]


def in_period(requests, from_day="", to_day=""):
    if from_day:
        requests = requests.where(F.col("dt") >= from_day)
    if to_day:
        requests = requests.where(F.col("dt") <= to_day)
    return requests


def client_counts(enriched):
    """(per network, over all networks): downloads, unique_ips and ip_days of the successful GET requests."""
    downloads = enriched.where((F.col("outcome") == "SUCCESS") & (F.col("http_method") == "GET"))
    counts = (
        F.count(F.lit(1)).alias("downloads"),
        F.countDistinct("ip").alias("unique_ips"),
        F.countDistinct("ip", "dt").alias("ip_days"),
    )
    by_network = downloads.groupBy("asn").agg(F.max("as_org").alias("as_org"), *counts)
    return by_network.orderBy(F.desc("downloads"), "asn"), downloads.agg(*counts)


def table_row(asn, as_org, counts, total):
    n, ips = counts["downloads"], counts["unique_ips"]
    return [asn, as_org, n, f"{n / max(total, 1):.4f}", ips, counts["ip_days"], f"{n / max(ips, 1):.1f}"]


def main():
    from_day, to_day = (os.environ.get(name, "").strip() for name in ("FROM_DAY", "TO_DAY"))
    top_n = int(os.environ.get("TOP_N", "15"))
    spark = SparkSession.builder.appName("network_clients").getOrCreate()
    spark.sparkContext.addPyFile(geoip.__file__)
    try:
        month = geo.choose_month(spark)
        if month is None:
            return 1
        enriched = in_period(geo.enriched_requests(spark, month), from_day, to_day).cache()
        by_network, overall = client_counts(enriched)
        total = overall.first()
        rows = by_network.limit(top_n).collect()
        days = enriched.agg(F.min("dt"), F.max("dt"), F.countDistinct("dt")).first()
    finally:
        spark.stop()

    # After Spark has stopped, so its log lines do not split the table.
    if not total["downloads"]:
        print(f"no downloads from {from_day or 'the start'} to {to_day or 'the end'}", file=sys.stderr)
        return 1
    print(f"# {days[0]} to {days[1]}, {days[2]} days with data, dbip-lite {month}")
    out = csv.writer(sys.stdout)
    out.writerow(COLUMNS)
    for r in rows:
        out.writerow(table_row(r["asn"], r["as_org"], r, total["downloads"]))
    out.writerow(table_row("", "all networks", total, total["downloads"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
