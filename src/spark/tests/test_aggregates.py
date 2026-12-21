"""Transformations of the dashboard batch jobs (package_aggregates, mirror_aggregates, release_lag, data_quality)
on small DataFrames.

They need PySpark, so they run in the Spark image and are skipped elsewhere (PySpark is in /opt/spark/python):
  docker compose run --rm --no-deps -e HOME=/tmp --entrypoint bash -v $PWD/src/spark:/work:ro -w /work spark-master -c \
    'pip install --user -q pytest; export PYTHONPATH=/work/jobs:/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip);
     python3 -m pytest -p no:cacheprovider tests/test_aggregates.py'
"""

from datetime import date, datetime, timezone

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import mirror_aggregates as mirror  # noqa: E402
import package_aggregates as packages  # noqa: E402
import release_lag as lag  # noqa: E402
import data_quality as quality  # noqa: E402
import package_daily_downloads as daily_job  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("test_aggregates")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false").getOrCreate()
    )
    yield session
    session.stop()


def rows_of(df, *columns):
    return {tuple(r[c] for c in columns[:-1]): r[columns[-1]] for r in df.collect()}


# --- package_aggregates -----------------------------------------------------------------------

def test_snapshot_day():
    today = date(2026, 12, 21)
    assert packages.snapshot_day("2026-12-21", today) == date(2026, 12, 20)  # today is not complete
    assert packages.snapshot_day("2026-12-20", today) == date(2026, 12, 20)
    assert packages.snapshot_day("2026-12-06", today) == date(2026, 12, 6)  # stale data: its newest day
    assert packages.snapshot_day("2026-12-21", today, pinned="2026-11-30") == date(2026, 11, 30)


def download(package, ip, dt, version="1.0", outcome="SUCCESS", method="GET"):
    return (ip, method, package, version, outcome, dt, "10")


def test_top_packages_windows_ranks_and_distinct_ips(spark):
    as_of = date(2026, 12, 20)
    data = [
        # a: 3 downloads on the day from 2 addresses, 1 a week before from a third
        download("a", "ip1", "2026-12-20"), download("a", "ip1", "2026-12-20"), download("a", "ip2", "2026-12-20"),
        download("a", "ip3", "2026-12-14"),
        # b: only in the 30-day window; c: only 90 days back; d: 91 days back (outside every window)
        download("b", "ip1", "2026-12-01"), download("b", "ip2", "2026-12-01"),
        download("c", "ip1", "2026-10-05"),
        download("d", "ip1", "2026-09-20"),
        # after as_of, failed and non-GET requests do not count
        download("a", "ip9", "2026-12-21"), download("a", "ip8", "2026-12-20", outcome="FAILURE"),
        download("a", "ip7", "2026-12-20", method="HEAD"),
    ]
    df = spark.createDataFrame(data, packages.SOURCE_SCHEMA)
    top = packages.top_packages(packages.downloads_from(df), as_of).collect()
    by_name = {r["package_name"]: r for r in top}
    assert set(by_name) == {"a", "b", "c"}
    a = by_name["a"]
    assert (a["downloads_1d"], a["downloads_7d"], a["downloads_30d"], a["downloads_90d"]) == (3, 4, 4, 4)
    assert (a["unique_ips_1d"], a["unique_ips_7d"]) == (2, 3)  # distinct over the window, not summed
    assert (a["rank_1d"], a["rank_7d"], a["rank_30d"], a["rank_90d"]) == (1, 1, 1, 1)
    b, c = by_name["b"], by_name["c"]
    assert (b["downloads_7d"], b["downloads_30d"], b["rank_7d"], b["rank_30d"], b["rank_90d"]) == (0, 2, None, 2, 2)
    assert (c["downloads_30d"], c["downloads_90d"], c["rank_30d"], c["rank_90d"]) == (0, 1, None, 3)
    assert a["as_of"] == as_of and a["dt"] == "2026-12-20"


def test_top_packages_ties_break_by_ips_then_name(spark):
    data = [download("z", "ip1", "2026-12-20"), download("y", "ip1", "2026-12-20"), download("y", "ip1", "2026-12-20"),
            download("x", "ip1", "2026-12-20"), download("x", "ip2", "2026-12-20")]
    df = spark.createDataFrame(data, packages.SOURCE_SCHEMA)
    top = packages.top_packages(packages.downloads_from(df), date(2026, 12, 20))
    assert rows_of(top, "package_name", "rank_1d") == {("x",): 1, ("y",): 2, ("z",): 3}  # x has 2 IPs; y, z: name


def test_version_daily(spark):
    data = [download("a", "ip1", "2026-12-20", "1.0"), download("a", "ip2", "2026-12-20", "1.0"),
            download("a", "ip1", "2026-12-20", "1.1"), download("a", "ip1", "2026-12-19", "1.0")]
    df = spark.createDataFrame(data, packages.SOURCE_SCHEMA)
    out = packages.version_daily(packages.downloads_from(df))
    assert rows_of(out, "package_name", "dt", "version", "downloads") == {
        ("a", "2026-12-20", "1.0"): 2, ("a", "2026-12-20", "1.1"): 1, ("a", "2026-12-19", "1.0"): 1}
    assert rows_of(out, "dt", "version", "unique_ips")[("2026-12-20", "1.0")] == 2


# --- mirror_aggregates ------------------------------------------------------------------------

def test_request_types_and_status_classes(spark):
    paths = {
        "/src/contrib/ggplot2_3.5.1.tar.gz": "Package file",
        "/bin/windows/contrib/4.5/Ckmeans.1d.dp_4.3.5.zip": "Package file",
        "/src/contrib/Archive/ggplot2/ggplot2_3.4.0.tar.gz": "Archive",
        "/src/contrib/PACKAGES.gz": "Index",
        "/bin/macosx/big-sur-arm64/contrib/4.5/PACKAGES": "Index",
        "/bin/windows/base/R-4.6.1-win.exe": "R itself",
        "/bin/macosx/base/R-4.6.1-arm64.pkg": "R itself",
        "/web/packages/ggplot2/index.html": "Web page",
        "/": "Web page",
        "/favicon.ico": "Web page",
        "/robots.txt": "Other",
    }
    df = spark.createDataFrame([(p,) for p in paths], ["path"]).withColumn("type", mirror.request_type(F.col("path")))
    assert {r["path"]: r["type"] for r in df.collect()} == paths
    statuses = spark.createDataFrame([(s,) for s in (100, 200, 206, 304, 403, 404, 416, 500, 503)], ["status"])
    got = {r["status"]: r["c"] for r in statuses.withColumn("c", mirror.status_class(F.col("status"))).collect()}
    assert got == {100: "1xx", 200: "2xx", 206: "2xx", 304: "3xx", 403: "Other 4xx", 404: "404", 416: "Other 4xx",
                   500: "5xx", 503: "5xx"}


def ts(day, hour):
    return datetime(2026, 12, day, hour, 30, tzinfo=timezone.utc)


def test_daily_requests_and_hourly(spark):
    requests = spark.createDataFrame(
        [(ts(20, 23), "ip1", "/src/contrib/a_1.0.tar.gz", 200, 100),
         (ts(20, 23), "ip2", "/src/contrib/a_1.0.tar.gz", 404, None),
         (ts(21, 0), "ip1", "/src/contrib/PACKAGES.gz", 200, 50),
         (ts(21, 0), "ip1", "/src/contrib/PACKAGES", 200, 25)],
        mirror.LOGS_SCHEMA,
    ).withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd")).withColumn("hour", F.hour("event_ts"))
    downloads = spark.createDataFrame(
        [("GET", "SUCCESS", "2026-12-20", "23"), ("GET", "FAILURE", "2026-12-20", "23"),
         ("HEAD", "SUCCESS", "2026-12-20", "23"), ("GET", "SUCCESS", "2026-12-21", "00")],
        mirror.DOWNLOADS_SCHEMA,
    )
    daily = mirror.daily_requests(requests)
    assert rows_of(daily, "dt", "status_class", "request_type", "requests") == {
        ("2026-12-20", "2xx", "Package file"): 1, ("2026-12-20", "404", "Package file"): 1,
        ("2026-12-21", "2xx", "Index"): 2}
    assert rows_of(daily, "dt", "status_class", "request_type", "bytes_sent")[("2026-12-21", "2xx", "Index")] == 75
    assert rows_of(daily, "dt", "status_class", "request_type", "bytes_sent")[("2026-12-20", "404", "Package file")] == 0
    hourly = {(r["dt"], r["hour"]): r for r in mirror.hourly(requests, downloads).collect()}
    late, midnight = hourly[("2026-12-20", 23)], hourly[("2026-12-21", 0)]
    assert (late["requests"], late["downloads"], late["bytes_sent"], late["unique_ips"], late["failed_requests"]) == (2, 1, 100, 2, 1)
    assert (midnight["requests"], midnight["downloads"], midnight["unique_ips"], midnight["failed_requests"]) == (2, 1, 1, 0)


# --- release_lag ------------------------------------------------------------------------------

def gh(event_type, when, repo, pkgs, tag=None, ref=None, ref_type=None):
    return (event_type, when, repo, pkgs, ref, ref_type, tag)


def test_releases_versions_sources_and_duplicates(spark):
    events = spark.createDataFrame([
        gh("ReleaseEvent", ts(1, 10), "o/a", ["a"], tag="v1.2.0"),
        gh("CreateEvent", ts(1, 9), "o/a", ["a"], ref="v1.2.0", ref_type="tag"),  # earlier tag: wins
        gh("ReleaseEvent", ts(2, 8), "cran/a", ["a"], tag="1.2-0"),
        gh("ReleaseEvent", ts(2, 9), "o/a", ["a"], tag="nightly"),
        gh("CreateEvent", ts(2, 9), "o/a", ["a"], ref="main", ref_type="branch"),
        gh("PushEvent", ts(2, 9), "o/a", ["a"]),
        gh("ReleaseEvent", ts(3, 9), "mono/big", ["b", "c"], tag="big-v2.0"),
        gh("ReleaseEvent", ts(3, 9), "o/nopkg", [], tag="v1.0"),
    ], lag.GITHUB_SCHEMA)
    got = {(r["package_name"], r["source"]): r for r in lag.releases(events).collect()}
    assert set(got) == {("a", "upstream"), ("a", "cran"), ("b", "upstream"), ("c", "upstream")}
    up = got[("a", "upstream")]
    assert (up["version_key"], up["release_ts"], up["tag"], up["repo_name"]) == ("1.2.0", ts(1, 9).replace(tzinfo=None), "v1.2.0", "o/a")
    assert got[("a", "cran")]["version_key"] == "1.2.0"  # "-" is "."
    assert got[("b", "upstream")]["version_key"] == "2.0" and got[("b", "upstream")]["repo_name"] == "mono/big"


def hour(day, h):
    return datetime(2026, 12, day, h)


def test_release_lag_peak_window_and_filters(spark):
    releases = spark.createDataFrame(
        [("a", "upstream", "1.2.0", datetime(2026, 12, 1, 10, 30), "v1.2.0", "o/a"),
         ("a", "cran", "1.2.0", datetime(2026, 12, 2, 8, 0), "1.2-0", "cran/a"),
         ("d", "upstream", "1.0", datetime(2026, 12, 15, 0, 0), "v1.0", "o/d"),   # horizon not over yet
         ("e", "upstream", "1.0", datetime(2026, 12, 1, 0, 0), "v1.0", "o/e"),    # too few downloads
         ("f", "upstream", "1.0", datetime(2026, 12, 1, 0, 0), "v1.0", "o/f")],   # tie between two hours
        ["package_name", "source", "version_key", "release_ts", "tag", "repo_name"])
    hourly = spark.createDataFrame(
        [("a", "1.2.0", hour(2, 9), 2, "1.2-0"), ("a", "1.2.0", hour(2, 10), 5, "1.2-0"), ("a", "1.2.0", hour(9, 10), 1, "1.2-0"),
         ("a", "1.2.0", hour(12, 10), 40, "1.2-0"),  # after the 10-day horizon of the first release
         ("d", "1.0", hour(16, 0), 50, "1.0"),
         ("e", "1.0", hour(1, 5), 2, "1.0"),
         ("f", "1.0", hour(3, 7), 3, "1.0"), ("f", "1.0", hour(2, 7), 3, "1.0"),
         ("a", "9.9", hour(2, 10), 99, "9.9")],  # another version of a: not matched
        ["package_name", "version_key", "hour_ts", "n", "version"])
    out = lag.release_lag(releases, hourly, datetime(2026, 12, 20), horizon_days=10, min_downloads=3)
    got = {(r["package_name"], r["source"]): r for r in out.collect()}
    assert set(got) == {("a", "upstream"), ("a", "cran"), ("f", "upstream")}
    up = got[("a", "upstream")]
    assert up["peak_ts"] == hour(2, 10) and up["peak_downloads"] == 5 and up["version"] == "1.2-0"
    assert up["lag_hours"] == 23.5 and up["downloads_7d"] == 7  # the 8 downloads of the horizon, minus day 9's
    assert up["dt"] == "2026-12-01"
    cran = got[("a", "cran")]
    assert cran["lag_hours"] == 2.0 and cran["downloads_7d"] == 7
    assert got[("f", "upstream")]["peak_ts"] == hour(2, 7)  # the earliest of the tied hours


def test_release_inside_the_peak_hour_has_no_negative_lag(spark):
    releases = spark.createDataFrame([("a", "upstream", "1.0", datetime(2026, 12, 1, 10, 45), "v1.0", "o/a")],
                                     ["package_name", "source", "version_key", "release_ts", "tag", "repo_name"])
    hourly = spark.createDataFrame([("a", "1.0", hour(1, 10), 9, "1.0")],
                                   ["package_name", "version_key", "hour_ts", "n", "version"])
    out = lag.release_lag(releases, hourly, datetime(2026, 12, 20), horizon_days=7, min_downloads=1).first()
    assert out["lag_hours"] == 0.0


def test_hourly_downloads_key_versions_like_r(spark):
    rows = [("a", "1.2-0", "GET", "SUCCESS", "2026-12-02", "09"), ("a", "1.2.0", "GET", "SUCCESS", "2026-12-02", "09"),
            ("a", "1.2-0", "GET", "FAILURE", "2026-12-02", "09"), ("a", "1.2-0", "HEAD", "SUCCESS", "2026-12-02", "09")]
    out = lag.hourly_downloads(spark.createDataFrame(rows, lag.DOWNLOADS_SCHEMA)).collect()
    assert len(out) == 1 and out[0]["n"] == 2 and out[0]["version_key"] == "1.2.0"
    assert out[0]["hour_ts"] == datetime(2026, 12, 2, 9)


# --- data_quality: accepted records -----------------------------------------------------------

def test_accepted_counts_by_day_of_the_time_column(spark, tmp_path):
    path = "file://" + str(tmp_path / "clean")  # the image's default file system is HDFS
    spark.createDataFrame([(ts(20, 23),), (ts(20, 23),), (ts(21, 0),)], ["arrival_ts"]).write.parquet(path)
    out = quality.accepted(spark, "cran_mirror_logs", path, "arrival_ts").collect()
    assert {(r["dt"], r["records"], r["reason"], r["source"]) for r in out} == {
        ("2026-12-20", 2, "accepted", "cran_mirror_logs"), ("2026-12-21", 1, "accepted", "cran_mirror_logs")}


# --- package_daily_downloads: the totals per day ----------------------------------------------


def test_daily_totals_count_a_client_once_across_packages(spark):
    records = spark.createDataFrame([
        ("1.1.1.1", "GET", "a", "source", "SUCCESS", "2026-12-07", "00"),
        ("1.1.1.1", "GET", "b", "windows", "SUCCESS", "2026-12-07", "01"),
        ("2.2.2.2", "GET", "a", "macos", "SUCCESS", "2026-12-07", "01"),
        ("3.3.3.3", "GET", "c", "source", "FAILURE", "2026-12-07", "02"),
    ], daily_job.SOURCE_SCHEMA)
    (day,) = daily_job.daily_totals(records).collect()
    assert (day["downloads"], day["failed_requests"], day["unique_ips"], day["active_packages"]) == (3, 1, 2, 2)
    assert (day["source_downloads"], day["windows_downloads"], day["macos_downloads"]) == (1, 1, 1)
    assert sum(r["downloads"] for r in daily_job.package_days(records).collect()) == 3
