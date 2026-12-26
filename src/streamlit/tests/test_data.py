"""Data layer: the sample source and the Cassandra source's handling of missing tables."""

from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pandas as pd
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
    # All of the sample hour, except the part of the current minute that is still to come.
    current = sample.log["minute"].value_counts().max()
    assert len(sample.log) - current <= mins["requests"].sum() <= len(sample.log)


def test_minutes_still_being_counted_are_kept_apart(monkeypatch):
    mins = pd.DataFrame({"minute": [datetime(2026, 12, 20, 12, m) for m in (28, 29, 30)]})

    def counting(clock):
        monkeypatch.setenv("DASHBOARD_NOW", f"2026-12-20T{clock}Z")
        complete, rest = data.split_minutes(mins)
        assert len(complete) + len(rest) == 3
        return [m.minute for m in rest["minute"]]

    assert counting("12:30:05") == [29, 30]  # the last records of 12:29 may still arrive
    assert counting("12:30:15") == [30]


def test_today_so_far_adds_up_the_minutes(monkeypatch):
    monkeypatch.setenv("DASHBOARD_NOW", "2026-12-20T12:30:20Z")
    rows = [{"minute": datetime(2026, 12, 20, 12, 29), "requests": 180, "downloads": 140},
            {"minute": datetime(2026, 12, 20, 12, 30), "requests": 60, "downloads": 40}]

    class Session:
        def execute(self, cql, params=()):
            return rows

    today = data.CassandraSource(Session()).rt_today()
    assert (today["requests"], today["downloads"], today["newest"]) == (240, 180, None)  # no updated_at column yet
    rows[0]["updated_at"], rows[1]["updated_at"] = None, datetime(2026, 12, 20, 12, 30, 17)
    assert data.CassandraSource(Session()).rt_today()["newest"] == datetime(2026, 12, 20, 12, 30, 17)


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


def test_sample_top_packages_rank_every_window(sample):
    for window in (1, 7, 30, 90):
        top = sample.top_packages(window)
        assert list(top["rank"]) == list(range(1, len(top) + 1))
        assert top["downloads"].is_monotonic_decreasing and (top["downloads"] > 0).all()
        assert top.attrs["as_of"] == sample.end
    # A longer window holds the shorter ones.
    assert sample.top_packages(90)["downloads"].sum() > sample.top_packages(7)["downloads"].sum()


def test_cassandra_top_packages_takes_the_newest_snapshot_and_the_window():
    from cassandra.util import Date
    new = date(2026, 12, 19)
    rows = [
        {"as_of": Date(new), "package_name": "a", "downloads_1d": 0, "downloads_30d": 5, "unique_ips_1d": 0,
         "unique_ips_30d": 2, "rank_1d": None, "rank_30d": 2},
        {"as_of": Date(new), "package_name": "b", "downloads_1d": 3, "downloads_30d": 9, "unique_ips_1d": 1,
         "unique_ips_30d": 4, "rank_1d": 1, "rank_30d": 1},
    ]
    src = data.CassandraSource(FakeSession({"batch_top_packages": rows}))
    day = src.top_packages(1)
    assert list(day["package_name"]) == ["b"] and day.attrs["as_of"] == new  # a had no download that day
    month = src.top_packages(30)
    assert list(month["package_name"]) == ["b", "a"] and list(month["rank"]) == [1, 2]
    assert list(month["downloads"]) == [9, 5] and list(month["unique_ips"]) == [4, 2]
    assert data.CassandraSource(FakeSession({})).top_packages(30) is None


def test_cassandra_hourly_has_a_utc_timestamp_per_hour():
    from cassandra.util import Date
    rows = [{"day": Date(date(2026, 12, 20)), "hour": 5, "bytes_sent": 7}]
    hourly = data.CassandraSource(FakeSession({"batch_mirror_hourly": rows})).mirror_hourly(date(2026, 12, 20), date(2026, 12, 20))
    assert hourly["hour"].iloc[0].isoformat() == "2026-12-20T05:00:00+00:00"


def test_cassandra_archive_share_counts_served_package_files():
    from cassandra.util import Date
    day = Date(date(2026, 12, 20))
    rows = [
        {"day": day, "status_class": "2xx", "request_type": "Package file", "requests": 70},
        {"day": day, "status_class": "3xx", "request_type": "Archive", "requests": 10},
        {"day": day, "status_class": "404", "request_type": "Archive", "requests": 99},
        {"day": day, "status_class": "2xx", "request_type": "Index", "requests": 99},
    ]
    share = data.CassandraSource(FakeSession({"batch_mirror_daily_requests": rows})).archive_share()
    # The fake session answers every one of the 30 daily queries with the same rows.
    assert list(share["downloads"]) == [70 * 30, 10 * 30]


def test_pinned_clock(monkeypatch):
    monkeypatch.setenv("DASHBOARD_NOW", "2026-12-20T20:58:00Z")
    assert data.now().isoformat() == "2026-12-20T20:58:00+00:00"


def test_cassandra_live_minutes_are_the_last_hour_oldest_first(monkeypatch):
    from datetime import datetime
    monkeypatch.setenv("DASHBOARD_NOW", "2026-12-20T00:30:00Z")
    at = datetime(2026, 12, 20, 0, 30)

    class ByDay:
        def execute(self, cql, params=()):
            (day,) = params
            # newest first, as the table's clustering order returns them
            return [{"minute": m} for m in (at - timedelta(minutes=n) for n in range(0, 90)) if m.date() == day]

    mins = data.CassandraSource(ByDay()).rt_minute()
    assert list(mins["minute"]) == [at - timedelta(minutes=n) for n in range(59, -1, -1)]  # across midnight


def test_cassandra_package_without_a_release_keeps_the_columns():
    src = data.CassandraSource(FakeSession({"batch_release_lag": []}))
    releases = src.package_releases("rlang")
    assert releases.empty and releases[releases["source"] == "cran"].empty


def test_cassandra_large_reads_are_cached_and_returned_as_copies():
    calls = []

    class Counting(FakeSession):
        def execute(self, cql, params=()):
            calls.append(cql)
            return super().execute(cql, params)

    day = date(2026, 12, 6)
    src = data.CassandraSource(Counting({"batch_network_daily_downloads": [{"asn": 1, "downloads": 2}]}))
    first = src.network_daily(day, day)
    first["is_cloud"] = True
    assert "is_cloud" not in src.network_daily(day, day).columns
    assert len(calls) == 1


def test_cassandra_freshness_reads_a_few_rows():
    from datetime import datetime
    rows = [{"computed_at": datetime(2026, 12, 20, 2)}, {"computed_at": datetime(2026, 12, 21, 2)}]
    src = data.CassandraSource(FakeSession({"batch_package_daily_downloads": rows}))
    assert src.freshness() == datetime(2026, 12, 21, 2)


def test_complete_days_leave_out_the_day_the_job_ran_on(monkeypatch):
    import pandas as pd
    monkeypatch.setenv("DASHBOARD_NOW", "2026-12-22T01:00:00Z")  # the next run has not happened yet
    df = pd.DataFrame({"day": [date(2026, 12, 20), date(2026, 12, 21)], "downloads": [50000, 700],
                       "computed_at": [pd.Timestamp("2026-12-21 02:09")] * 2})
    assert list(data.complete_days(df)["day"]) == [date(2026, 12, 20)]


def test_cassandra_daily_totals_fall_back_to_the_package_rows():
    day = date(2026, 12, 6)
    rows = [{"package_name": p, "day": day, "downloads": n, "unique_ips": 1, "failed_requests": 0}
            for p, n in (("a", 2), ("b", 0))]
    src = data.CassandraSource(FakeSession({"batch_package_daily_downloads": rows}))
    totals = src.daily_totals(day, day)  # batch_daily_downloads does not exist yet
    assert list(totals["downloads"]) == [2] and list(totals["active_packages"]) == [1]


def test_github_backlog_day_is_left_out_only_if_it_was_a_backlog():
    import pandas as pd
    one, two = date(2026, 12, 6), date(2026, 12, 7)
    dq = pd.DataFrame([(one, "github_repo_updates", "accepted", 30), (one, "github_repo_updates", "stale_timestamp", 70),
                       (one, "cran_mirror_logs", "accepted", 10), (two, "github_repo_updates", "accepted", 40)],
                      columns=["day", "source", "reason", "records"])
    rest, dropped = data.drop_backlog_day(dq, one)
    assert dropped == 70 and rest["records"].sum() == 50
    ordinary, dropped = data.drop_backlog_day(dq[dq["reason"] == "accepted"], one)
    assert dropped == 0 and len(ordinary) == 3


def test_map_bubbles_merge_a_square_and_keep_every_download():
    import pandas as pd
    loc = pd.DataFrame([("Poland", "Warsaw", 52.2, 21.0, 30), ("Poland", "Warsaw", 52.2, 21.0, 30),
                        ("Poland", "Pruszkow", 52.1, 20.8, 20), ("Chile", "Santiago", -33.4, -70.6, 5),
                        ("Unknown", "", None, None, 7)],
                       columns=["country_name", "city", "latitude", "longitude", "downloads"])
    bubbles = data.map_bubbles(loc)
    assert list(bubbles["label"]) == ["Warsaw, Poland and 1 nearby", "Santiago, Chile"]
    assert list(bubbles["downloads"]) == [80, 5]  # the place without coordinates was never on the map
    assert bubbles["latitude"].iloc[0] == pytest.approx(52.175, abs=0.01)  # weighted towards the busier city


def test_curve_ranks_keep_the_ends_and_the_labelled_points():
    ranks = data.curve_ranks(31351)
    assert len(ranks) <= 303 and {1, 2, 10, 100, 31351} <= set(ranks)
    assert list(data.curve_ranks(5)) == [1, 2, 3, 4, 5]
