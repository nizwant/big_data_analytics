"""Data layer: the sample source and the Cassandra source's handling of missing tables."""

from datetime import date, timedelta
from types import SimpleNamespace

import pytest

import data


@pytest.fixture(scope="module")
def sample():
    return data.SampleSource()


def test_sample_log_parses_and_drops_the_monitor(sample):
    log = sample.log
    assert len(log) == 7420 - 480  # 480 lines come from the Uptime Kuma monitor
    assert not log["ip"].isin(data.MONITOR_IPS).any()
    assert log["is_download"].sum() > 1000


def test_daily_totals_match_across_views(sample):
    start, end = sample.date_bounds()
    pkg = sample.package_daily(start, end).groupby("day")["downloads"].sum()
    loc = sample.location_daily(start, end).groupby("day")["downloads"].sum()
    net = sample.network_daily(start, end).groupby("day")["downloads"].sum()
    assert (pkg == loc).all() and (pkg == net).all()


def test_platform_columns_add_up(sample):
    start, end = sample.date_bounds()
    df = sample.package_daily(start, end)
    assert (df["source_downloads"] + df["windows_downloads"] + df["macos_downloads"] == df["downloads"]).all()


def test_live_minutes_cover_one_hour(sample):
    mins = sample.rt_minute()
    assert len(mins) == 60
    assert mins["requests"].sum() == len(sample.log)


def test_heavy_rule(sample):
    hc = sample.heavy_clients()
    heavy = hc[hc["is_heavy"]]
    assert (heavy["requests"] >= 10).all() and (heavy["windows_5min"] >= 3).all()


def test_forecast_has_seven_days(sample):
    fc = sample.load_forecast()
    assert fc["predicted"].notna().sum() == 24 * 7
    assert (fc["lower"].dropna() <= fc["upper"].dropna()).all()


def test_request_type_and_status_class():
    assert data.request_type("/src/contrib/Archive/x/x_1.0.tar.gz") == "Archive"
    assert data.request_type("/bin/windows/contrib/4.6/x_1.0.zip") == "Package file"
    assert data.request_type("/src/contrib/PACKAGES.rds") == "Index"
    assert data.status_class(404) == "404" and data.status_class(503) == "5xx" and data.status_class(304) == "3xx"


class FakeSession:
    """Answers as Cassandra would: InvalidRequest for a table that does not exist."""

    def __init__(self, tables):
        self.tables = tables

    def execute(self, cql, params=()):
        from cassandra import InvalidRequest
        table = cql.split(" FROM ")[1].split()[0]
        if table not in self.tables:
            raise InvalidRequest(f"table {table} does not exist")
        return self.tables[table]


def test_cassandra_missing_table_is_none_and_dates_convert():
    from cassandra.util import Date
    day = date(2026, 12, 6)
    row = {"day": Date(day), "country_iso": "PL", "downloads": 5}
    src = data.CassandraSource(FakeSession({"batch_location_daily_downloads": [row]}))
    loc = src.location_daily(day, day)
    assert loc["day"].iloc[0] == day
    assert src.rt_minute() is None
    assert src.load_forecast() is None
    assert src.network_daily(day, day + timedelta(days=1)) is None
