"""Distinct client addresses per network over a period (network_clients.py). Needs PySpark: run it in the Spark image,
with the command at the top of test_aggregates.py, or it is skipped."""

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

import geo_daily_downloads as geo  # noqa: E402
import network_clients as clients  # noqa: E402

COLUMNS = "ip string, http_method string, outcome string, dt string, asn long, as_org string"


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("test_network_clients")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false").getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def requests(spark):
    def row(ip, dt, asn=8075, method="GET", outcome="SUCCESS"):
        return (ip, method, outcome, dt, asn, {8075: "Microsoft", 5617: "Orange"}[asn])

    return spark.createDataFrame([
        # One Microsoft address on three days, twice on the first; a second one on one day.
        row("m1", "2026-12-07"), row("m1", "2026-12-07"), row("m1", "2026-12-08"), row("m1", "2026-12-09"),
        row("m2", "2026-12-08"),
        row("o1", "2026-12-08", asn=5617),
        # Not downloads: neither the request nor its address counts.
        row("m3", "2026-12-08", outcome="FAILURE"), row("m4", "2026-12-08", method="HEAD"),
    ], COLUMNS)


def test_an_address_seen_on_several_days_counts_once(requests):
    by_network, overall = clients.client_counts(requests)
    rows = by_network.collect()
    assert [r["asn"] for r in rows] == [8075, 5617]  # most downloads first
    microsoft = rows[0]
    assert (microsoft["downloads"], microsoft["unique_ips"], microsoft["ip_days"]) == (5, 2, 4)
    total = overall.first()
    assert (total["downloads"], total["unique_ips"], total["ip_days"]) == (6, 3, 5)


def test_ip_days_is_the_sum_of_the_daily_view(requests):
    daily = geo.daily_view(requests, ["asn"], {}, "test").groupBy("asn").sum("unique_ips", "downloads").collect()
    by_network = {r["asn"]: r for r in clients.client_counts(requests)[0].collect()}
    for r in daily:
        assert r["sum(unique_ips)"] == by_network[r["asn"]]["ip_days"]
        assert r["sum(downloads)"] == by_network[r["asn"]]["downloads"]


def test_period_includes_both_ends(requests):
    def days(**period):
        return sorted({r["dt"] for r in clients.in_period(requests, **period).collect()})

    assert days(from_day="2026-12-08", to_day="2026-12-08") == ["2026-12-08"]
    assert days(from_day="2026-12-08") == ["2026-12-08", "2026-12-09"]
    assert days() == ["2026-12-07", "2026-12-08", "2026-12-09"]


def test_table_row():
    counts = {"downloads": 5, "unique_ips": 2, "ip_days": 4}
    assert clients.table_row(8075, "Microsoft", counts, 6) == [8075, "Microsoft", 5, "0.8333", 2, 4, "2.5"]
