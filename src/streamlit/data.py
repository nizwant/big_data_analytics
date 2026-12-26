"""Data access for the dashboard.

The app reads only the Cassandra keyspace cran_analytics (see src/streamlit/README.md). Every
method returns a pandas DataFrame, or None when its table does not exist yet, so a page can show
an empty state that names the missing task.

Two sources implement the same methods:
- CassandraSource: the real tables. Used when CASSANDRA_HOSTS is set and reachable.
- SampleSource: built from the one-hour sample log example_data/cran_logs_1h.txt (SAMPLE_LOG). Values
  measured in that hour are real; multi-day series, geography and networks are synthesised from it
  and are labelled "demo" on every page. DASHBOARD_SOURCE=sample forces it even with Cassandra.
"""

from __future__ import annotations

import os
import time
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import streamlit as st

KEYSPACE = os.environ.get("CASSANDRA_KEYSPACE", "cran_analytics")
_REPO_SAMPLE = Path(__file__).resolve().parent.parent.parent / "example_data" / "cran_logs_1h.txt"
SAMPLE_LOG = Path(os.environ.get("SAMPLE_LOG") or _REPO_SAMPLE)
MONITOR_IPS = {"192.168.95.3"}  # Uptime Kuma, excluded from clean data (CRAN_EXCLUDED_IPS)

LOG_LINE = re.compile(r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) (\S+)" (\d{3}) (\S+)')
PACKAGE_FILE = re.compile(r"^.*/([A-Za-z][A-Za-z0-9.]*)_([0-9][0-9.-]*)\.(tar\.gz|tgz|zip)$")
PACKAGE_INDEX = re.compile(r"/PACKAGES(\.rds|\.gz)?$")
R_BASE = re.compile(r"^/(bin/windows/base/|bin/macosx/.*\.pkg$|src/base/)")
WEB_SUFFIXES = (".html", ".htm", ".css", ".js", ".ico", ".png", ".svg", ".jpg", ".gif", ".pdf")

CASSANDRA_ERROR: str | None = None

# ASNs counted as cloud or hosting in the "cloud vs consumer" view.
CLOUD_ASNS = {16509, 14618, 15169, 396982, 8075, 24940, 16276, 23033, 14061, 63949, 20473, 13335}


BATCH_TTL_S = 600
# What a browser is sent: a map or a selector with tens of thousands of entries lags.
MAP_CELL_DEG = 2
PACKAGE_CHOICES = 1000
CURVE_POINTS = 300
# The minute job writes a request within about 10 s of its log line.
MINUTE_SETTLE_S = 15


def now() -> datetime:
    """The dashboard's clock (UTC). DASHBOARD_NOW pins it, to look at replayed or old data as if it were live."""
    pinned = os.environ.get("DASHBOARD_NOW", "").strip()
    if not pinned:
        return datetime.now(timezone.utc)
    at = datetime.fromisoformat(pinned.replace("Z", "+00:00"))
    return at.astimezone(timezone.utc) if at.tzinfo else at.replace(tzinfo=timezone.utc)


def map_bubbles(loc: pd.DataFrame, degrees: float = MAP_CELL_DEG) -> pd.DataFrame:
    """One bubble per square of the map instead of one per city, with all the downloads in it. It sits at the
    download-weighted middle of its cities and is named after the busiest one."""
    cities = (loc.dropna(subset=["latitude", "longitude"])
              .groupby(["country_name", "city", "latitude", "longitude"], dropna=False, as_index=False)["downloads"].sum()
              .sort_values("downloads", ascending=False))
    cities = cities.assign(cell_y=cities["latitude"] // degrees, cell_x=cities["longitude"] // degrees,
                           lat=cities["latitude"] * cities["downloads"], lon=cities["longitude"] * cities["downloads"])
    cells = cities.groupby(["cell_y", "cell_x"], sort=False).agg(
        city=("city", "first"), country_name=("country_name", "first"), places=("city", "size"),
        downloads=("downloads", "sum"), lat=("lat", "sum"), lon=("lon", "sum")).reset_index(drop=True)
    weight = cells["downloads"].clip(lower=1)
    name = cells["city"].where(cells["city"].fillna("") != "", "Unnamed place") + ", " + cells["country_name"].fillna("Unknown")
    more = cells["places"] - 1
    return pd.DataFrame({
        "latitude": (cells["lat"] / weight).round(2), "longitude": (cells["lon"] / weight).round(2),
        "label": name + more.map(lambda n: f" and {n} nearby" if n else ""), "downloads": cells["downloads"]})


def curve_ranks(n: int, points: int = CURVE_POINTS) -> np.ndarray:
    """Ranks 1..n to draw on a log axis: evenly spread there, with every rank at the start."""
    if n <= points:
        return np.arange(1, n + 1)
    return np.unique(np.concatenate([np.geomspace(1, n, points).round().astype(int), [10, 100, n]]))


def complete_days(df: pd.DataFrame) -> pd.DataFrame:
    """Drops the days a batch view has only in part: today, and the day the job ran on (between midnight
    and the next run, the newest day in the view holds only the hours before that run)."""
    cutoff = now().date()
    if "computed_at" in df and df["computed_at"].notna().any():
        cutoff = min(cutoff, df["computed_at"].max().date())
    days = pd.to_datetime(df["hour"] if "day" not in df else df["day"])
    return df[days.dt.date < cutoff]


def split_minutes(mins: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The live minutes that are over, and the ones still being counted: the current minute and, for the first
    MINUTE_SETTLE_S of it, the one before, whose last records may still be on their way."""
    over = mins["minute"] <= (now() - timedelta(seconds=60 + MINUTE_SETTLE_S)).replace(tzinfo=None)
    return mins[over], mins[~over]


def drop_backlog_day(dq: pd.DataFrame, first_day: date | None) -> tuple[pd.DataFrame, int]:
    """Leaves out the first day of GitHub collection if it was a backlog: the poller's first poll returns
    months of history, which the ingest job drops as too old. Returns the rest and the dropped count."""
    day_one = (dq["source"] == "github_repo_updates") & (dq["day"] == first_day)
    accepted = dq.loc[day_one & (dq["reason"] == "accepted"), "records"].sum()
    stale = int(dq.loc[day_one & (dq["reason"] == "stale_timestamp"), "records"].sum())
    return (dq[~day_one], stale) if stale > accepted else (dq, 0)


def target_system(path: str) -> str | None:
    m = PACKAGE_FILE.match(path)
    if not m:
        return None
    kind = m.group(3)
    if kind == "zip" and path.startswith("/bin/windows/"):
        return "windows"
    if kind == "tgz" and path.startswith("/bin/macosx/"):
        return "macos"
    if kind == "tar.gz" and path.startswith(("/src/contrib/", "/contrib/main/")):
        return "source"
    return None


def request_type(path: str) -> str:
    if PACKAGE_FILE.match(path):
        return "Archive" if "/Archive/" in path else "Package file"
    if PACKAGE_INDEX.search(path):
        return "Index"
    if R_BASE.match(path):
        return "R itself"
    if path.startswith("/web/") or path.lower().endswith(WEB_SUFFIXES) or path == "/":
        return "Web page"
    return "Other"


def status_class(status: int) -> str:
    if status == 404:
        return "404"
    if status >= 500:
        return "5xx"
    if status >= 400:
        return "Other 4xx"
    return f"{status // 100}xx"


@dataclass
class Source:
    name: str
    is_demo: bool

    # Every method below returns None when its table is not available.
    def freshness(self) -> datetime | None: ...
    def date_bounds(self) -> tuple[date, date]: ...
    def package_daily(self, start: date, end: date) -> pd.DataFrame | None: ...

    def daily_totals(self, start: date, end: date) -> pd.DataFrame | None:
        """One row per day over all packages, summed here from the per-package rows."""
        pkg = self.package_daily(start, end)
        if pkg is None or pkg.empty:
            return pkg
        sums = [c for c in pkg.columns if c.endswith("downloads") or c in ("unique_ips", "failed_requests")]
        how = dict.fromkeys(sums, "sum") | ({"computed_at": "max"} if "computed_at" in pkg else {})
        days = pkg.groupby("day").agg(how)
        days["active_packages"] = pkg[pkg["downloads"] > 0].groupby("day").size()
        return days.fillna({"active_packages": 0}).reset_index()

    def package_days(self, package: str, start: date, end: date) -> pd.DataFrame | None:
        pkg = self.package_daily(start, end)
        return None if pkg is None else pkg[pkg["package_name"] == package]

    def first_day(self, source: str) -> date | None:
        """The first day data_quality counted records of the source."""
        return None
    def top_packages(self, window_days: int) -> pd.DataFrame | None: ...
    def package_trend(self, packages: list[str], end: date, days: int) -> pd.DataFrame | None: ...
    def location_daily(self, start: date, end: date) -> pd.DataFrame | None: ...
    def network_daily(self, start: date, end: date) -> pd.DataFrame | None: ...
    def rt_minute(self) -> pd.DataFrame | None: ...
    def rt_top_packages(self, window_min: int) -> pd.DataFrame | None: ...
    def rt_surge_alerts(self) -> pd.DataFrame | None: ...
    def rt_github_releases(self) -> pd.DataFrame | None: ...
    def rt_release_pulse(self) -> pd.DataFrame | None: ...
    def rt_today(self) -> dict | None: ...
    def mirror_daily_requests(self, start: date, end: date) -> pd.DataFrame | None: ...
    def mirror_hourly(self, start: date, end: date) -> pd.DataFrame | None: ...
    def heavy_clients(self) -> pd.DataFrame | None: ...
    def load_forecast(self) -> pd.DataFrame | None: ...
    def release_lag(self) -> pd.DataFrame | None: ...
    def package_releases(self, package: str) -> pd.DataFrame | None: ...
    def package_version_daily(self, package: str) -> pd.DataFrame | None: ...
    def data_quality(self, start: date, end: date) -> pd.DataFrame | None: ...
    def model_runs(self) -> pd.DataFrame | None: ...
    def archive_share(self) -> pd.DataFrame | None: ...


# ---------------------------------------------------------------------------------------------
# Sample source
# ---------------------------------------------------------------------------------------------

@st.cache_data(show_spinner=False)
def _parse_sample() -> pd.DataFrame:
    rows = []
    with open(SAMPLE_LOG, encoding="utf-8") as f:
        for line in f:
            m = LOG_LINE.match(line)
            if not m:
                continue
            ip, ts, method, path, _proto, status, size = m.groups()
            pm = PACKAGE_FILE.match(path)
            rows.append({
                "ts": datetime.strptime(ts, "%d/%b/%Y:%H:%M:%S %z"),
                "ip": ip, "method": method, "path": path, "status": int(status),
                "bytes_sent": None if size == "-" else int(size),
                "package_name": pm.group(1) if pm else None,
                "package_version": pm.group(2) if pm else None,
                "target_system": target_system(path),
            })
    df = pd.DataFrame(rows)
    df = df[~df["ip"].isin(MONITOR_IPS)].reset_index(drop=True)  # as the clean topic does
    df["minute"] = ((df["ts"] - df["ts"].min()).dt.total_seconds() // 60).clip(upper=59).astype(int)
    df["request_type"] = df["path"].map(request_type)
    df["status_class"] = df["status"].map(status_class)
    df["is_download"] = df["target_system"].notna() & (df["status"] < 400) & (df["method"] == "GET")
    return df


def _diurnal(hour: np.ndarray) -> np.ndarray:
    """Relative traffic by UTC hour: low at night, peak in the European afternoon."""
    return 0.55 + 0.45 * np.cos((hour - 14) / 24 * 2 * np.pi)


def _weekday_factor(d: pd.Series | pd.DatetimeIndex) -> np.ndarray:
    wd = pd.DatetimeIndex(d).day_of_week
    return np.where(wd >= 5, 0.7, 1.0)


class SampleSource(Source):
    DAYS = 45

    def __init__(self):
        super().__init__("Sample log (1 hour) + synthesised history", True)
        if not SAMPLE_LOG.exists():
            raise FileNotFoundError(f"sample log not found: {SAMPLE_LOG} (set SAMPLE_LOG)")
        self.log = _parse_sample()
        self.end = datetime.now(timezone.utc).date() - timedelta(days=1)
        self.start = self.end - timedelta(days=self.DAYS - 1)

    def freshness(self):
        return datetime.combine(self.end + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc).replace(hour=4)

    def date_bounds(self):
        return self.start, self.end

    # --- batch: package downloads ------------------------------------------------------------
    def _daily_totals(self) -> pd.DataFrame:
        days = pd.date_range(self.start, self.end, freq="D")
        rng = np.random.default_rng(7)
        hour_dl = self.log["is_download"].sum() / _diurnal(np.array([16.5]))[0]
        base = hour_dl * _diurnal(np.arange(24)).sum()
        trend = np.linspace(0.92, 1.05, len(days))
        totals = base * _weekday_factor(days) * trend * rng.normal(1, 0.06, len(days))
        return pd.DataFrame({"day": days.date, "downloads": totals.round().astype(int)})

    @st.cache_data(show_spinner=False)
    def _package_daily_all(_self) -> pd.DataFrame:
        dl = _self.log[_self.log["is_download"]]
        per_pkg = dl.groupby("package_name").agg(
            n=("ip", "size"), ips=("ip", "nunique"),
            src=("target_system", lambda s: (s == "source").mean()),
            win=("target_system", lambda s: (s == "windows").mean()),
        )
        fails = _self.log[_self.log["package_name"].notna() & (_self.log["status"] >= 400)]
        fail_rate = len(fails) / max(len(dl), 1)
        weights = (per_pkg["n"] + 0.5).to_numpy()
        weights = weights / weights.sum()
        rng = np.random.default_rng(11)
        out = []
        for day, total in _self._daily_totals().itertuples(index=False):
            counts = rng.multinomial(total, weights)
            frame = pd.DataFrame({"package_name": per_pkg.index, "day": day, "downloads": counts})
            frame["unique_ips"] = np.maximum(1, (counts * (per_pkg["ips"] / per_pkg["n"]).to_numpy() * 0.9).round()).astype(int)
            frame.loc[frame["downloads"] == 0, "unique_ips"] = 0
            frame["source_downloads"] = (counts * per_pkg["src"].to_numpy()).round().astype(int)
            frame["windows_downloads"] = (counts * per_pkg["win"].to_numpy()).round().astype(int)
            frame["macos_downloads"] = frame["downloads"] - frame["source_downloads"] - frame["windows_downloads"]
            frame["failed_requests"] = rng.binomial(counts, fail_rate)
            out.append(frame)
        return pd.concat(out, ignore_index=True)

    def package_daily(self, start, end):
        df = self._package_daily_all()
        return df[(df["day"] >= start) & (df["day"] <= end)]

    def top_packages(self, window_days):
        """Ranking of the last window_days days (the sample's unique IPs are daily sums, not distinct counts)."""
        df = self._package_daily_all()
        df = df[(df["day"] > self.end - timedelta(days=window_days)) & (df["day"] <= self.end)]
        top = (df.groupby("package_name").agg(downloads=("downloads", "sum"), unique_ips=("unique_ips", "sum"))
               .query("downloads > 0").sort_values(["downloads", "unique_ips"], ascending=False).reset_index())
        top.insert(0, "rank", range(1, len(top) + 1))
        top.attrs["as_of"] = self.end
        return top

    def package_trend(self, packages, end, days):
        df = self._package_daily_all()
        df = df[df["package_name"].isin(packages) & (df["day"] > end - timedelta(days=days)) & (df["day"] <= end)]
        return df[["package_name", "day", "downloads"]]

    # --- batch: geography and networks ---------------------------------------------------------
    CITIES = [  # country_iso, country_name, region, city, lat, lon, weight
        ("US", "United States", "Virginia", "Ashburn", 39.04, -77.49, 14),
        ("US", "United States", "Oregon", "Boardman", 45.84, -119.70, 6),
        ("US", "United States", "California", "Mountain View", 37.39, -122.08, 5),
        ("US", "United States", "New York", "New York", 40.71, -74.01, 4),
        ("PL", "Poland", "Mazowieckie", "Warsaw", 52.23, 21.01, 9),
        ("PL", "Poland", "Małopolskie", "Kraków", 50.06, 19.94, 3.5),
        ("PL", "Poland", "Dolnośląskie", "Wrocław", 51.11, 17.03, 2.5),
        ("PL", "Poland", "Wielkopolskie", "Poznań", 52.41, 16.93, 2),
        ("PL", "Poland", "Pomorskie", "Gdańsk", 54.35, 18.65, 1.5),
        ("PL", "Poland", "Łódzkie", "Łódź", 51.76, 19.46, 1.2),
        ("DE", "Germany", "Hesse", "Frankfurt", 50.11, 8.68, 5),
        ("DE", "Germany", "Bavaria", "Nuremberg", 49.45, 11.08, 2.5),
        ("IE", "Ireland", "Leinster", "Dublin", 53.35, -6.26, 4),
        ("GB", "United Kingdom", "England", "London", 51.51, -0.13, 3.5),
        ("FR", "France", "Hauts-de-France", "Roubaix", 50.69, 3.18, 2.5),
        ("NL", "Netherlands", "North Holland", "Amsterdam", 52.37, 4.90, 2.5),
        ("CN", "China", "Beijing", "Beijing", 39.90, 116.40, 2),
        ("IN", "India", "Maharashtra", "Mumbai", 19.08, 72.88, 2),
        ("SE", "Sweden", "Stockholm", "Stockholm", 59.33, 18.07, 1),
        ("CZ", "Czechia", "Prague", "Prague", 50.08, 14.44, 1),
        ("UA", "Ukraine", "Kyiv City", "Kyiv", 50.45, 30.52, 1),
        ("ZZ", "Unknown", "", "", None, None, 0.8),
    ]
    NETWORKS = [  # asn, organisation, weight
        (16509, "Amazon.com, Inc.", 22), (15169, "Google LLC", 10), (8075, "Microsoft Corporation", 7),
        (24940, "Hetzner Online GmbH", 5), (16276, "OVH SAS", 3), (23033, "Wowrack.com", 3),
        (5617, "Orange Polska S.A.", 7), (12741, "Netia SA", 3), (6830, "Liberty Global (UPC Polska)", 3),
        (29314, "Vectra S.A.", 2), (8374, "Polkomtel (Plus)", 2), (3320, "Deutsche Telekom AG", 2),
        (7922, "Comcast Cable", 2), (8501, "PIONIER (Polish research network)", 4),
        (4134, "China Telecom", 1.5), (0, "Unknown", 0.8),
    ]

    def _split_daily(self, start, end, items, key_cols, seed):
        totals = self._daily_totals()
        totals = totals[(totals["day"] >= start) & (totals["day"] <= end)]
        w = np.array([it[-1] for it in items], dtype=float)
        rng = np.random.default_rng(seed)
        out = []
        for day, total in totals.itertuples(index=False):
            counts = rng.multinomial(total, rng.dirichlet(w * 40))
            for it, c in zip(items, counts):
                out.append({**dict(zip(key_cols, it[:-1])), "day": day, "downloads": int(c),
                            "unique_ips": int(max(1, c * rng.uniform(0.25, 0.6))) if c else 0,
                            "failed_requests": int(rng.binomial(c, 0.004))})
        return pd.DataFrame(out)

    def location_daily(self, start, end):
        return self._split_daily(start, end, self.CITIES,
                                 ["country_iso", "country_name", "region", "city", "latitude", "longitude"], 21)

    def network_daily(self, start, end):
        return self._split_daily(start, end, self.NETWORKS, ["asn", "as_org"], 31)

    # --- real time: replay of the sample hour, the last minute is "now" ------------------------
    def _replay_offset(self) -> int:
        return datetime.now(timezone.utc).minute

    def _replayed(self) -> pd.DataFrame:
        log = self.log.copy()
        off = self._replay_offset()
        log["age_min"] = (off - log["minute"]) % 60  # 0 = the current minute
        # Of the current minute only the part up to the current second has "happened".
        second = (log["ts"] - log["ts"].min()).dt.total_seconds() % 60
        return log[(log["age_min"] > 0) | (second <= datetime.now(timezone.utc).second)]

    def rt_minute(self):
        log = self._replayed()
        now = datetime.now(timezone.utc).replace(second=0, microsecond=0, tzinfo=None)  # naive, as from Cassandra
        g = log.groupby("age_min")
        df = pd.DataFrame({
            "requests": g.size(),
            "downloads": g["is_download"].sum(),
            "bytes_sent": g["bytes_sent"].sum(),
            "errors_4xx": g["status"].apply(lambda s: ((s >= 400) & (s < 500)).sum()),
            "errors_5xx": g["status"].apply(lambda s: (s >= 500).sum()),
            "unique_ips": g["ip"].nunique(),
        }).reindex(range(60), fill_value=0)
        df["minute"] = [now - timedelta(minutes=int(a)) for a in df.index]
        return df.sort_values("minute").reset_index(drop=True)

    def rt_top_packages(self, window_min):
        log = self._replayed()
        dl = log[log["is_download"] & (log["age_min"] < window_min)]
        top = (dl.groupby("package_name").agg(downloads=("ip", "size"), unique_ips=("ip", "nunique"))
               .sort_values(["unique_ips", "downloads"], ascending=False).head(20).reset_index())
        top.insert(0, "rank", range(1, len(top) + 1))
        return top

    def rt_surge_alerts(self):
        return None

    def rt_github_releases(self):
        return None

    def rt_release_pulse(self):
        return None

    def rt_today(self):
        return None

    # --- mirror health ------------------------------------------------------------------------
    def mirror_daily_requests(self, start, end):
        shares = (self.log.groupby(["status_class", "request_type"])
                  .agg(requests=("ip", "size"), bytes_sent=("bytes_sent", "sum")).reset_index())
        shares["share"] = shares["requests"] / shares["requests"].sum()
        mean_bytes = shares["bytes_sent"] / shares["requests"]
        hour_req = len(self.log) / _diurnal(np.array([16.5]))[0]
        totals = self._daily_totals()
        ratio = hour_req * _diurnal(np.arange(24)).sum() / totals["downloads"].mean()
        out = []
        rng = np.random.default_rng(41)
        for day, dl in totals[(totals["day"] >= start) & (totals["day"] <= end)].itertuples(index=False):
            req = dl * ratio
            for (_, r), mb in zip(shares.iterrows(), mean_bytes):
                n = int(rng.poisson(req * r["share"]))
                out.append({"day": day, "status_class": r["status_class"], "request_type": r["request_type"],
                            "requests": n, "bytes_sent": n * mb})
        return pd.DataFrame(out)

    def mirror_hourly(self, start, end):
        hours = pd.date_range(datetime.combine(start, datetime.min.time()),
                              datetime.combine(end, datetime.min.time()) + timedelta(hours=23), freq="h", tz="UTC")
        rng = np.random.default_rng(51)
        hour_req = len(self.log) / _diurnal(np.array([16.5]))[0]
        req = hour_req * _diurnal(hours.hour.to_numpy()) * _weekday_factor(hours.normalize()) * rng.normal(1, 0.07, len(hours))
        dl_share = self.log["is_download"].mean()
        mean_bytes = self.log["bytes_sent"].mean()
        return pd.DataFrame({"hour": hours, "requests": req.round(), "downloads": (req * dl_share).round(),
                             "bytes_sent": req * mean_bytes})

    def heavy_clients(self):
        """The heavy label of src/spark/jobs/heavy_clients.py applied to the sample hour."""
        log = self.log
        g = log.groupby("ip")
        df = pd.DataFrame({
            "requests": g.size(),
            "windows_5min": g["minute"].apply(lambda m: (m // 5).nunique()),
            "packages": g["package_name"].nunique(),
            "client_errors": g["status"].apply(lambda s: ((s >= 400) & (s < 500)).sum()),
            "first": g["ts"].min(), "last": g["ts"].max(),
        })
        span = (df["last"] - df["first"]).dt.total_seconds().clip(lower=60) / 60
        df["rate_per_min"] = df["requests"] / span
        df["is_heavy"] = (df["requests"] >= 10) & (df["windows_5min"] >= 3)
        return df.drop(columns=["first", "last"]).reset_index().sort_values("requests", ascending=False)

    def load_forecast(self):
        """Seasonal-naive baseline on the synthesised history (the BL-A model replaces it)."""
        hist = self.mirror_hourly(self.end - timedelta(days=20), self.end)
        s = hist.set_index("hour")["downloads"]
        future = pd.date_range(s.index[-1] + timedelta(hours=1), periods=24 * 7, freq="h")
        lag1, lag2 = s.shift(168), s.shift(336)
        resid = (s - (lag1 + lag2) / 2).dropna()
        sigma = resid.std()
        pred = [(s.get(t - timedelta(days=7), np.nan) + s.get(t - timedelta(days=14), np.nan)) / 2 for t in future]
        fc = pd.DataFrame({"hour": future, "predicted": pred})
        fc["lower"] = (fc["predicted"] - 1.64 * sigma).clip(lower=0)
        fc["upper"] = fc["predicted"] + 1.64 * sigma
        actual = s[s.index > s.index[-1] - timedelta(days=7)].rename("actual").reset_index()
        return pd.concat([actual, fc], ignore_index=True)

    def release_lag(self):
        return None

    def package_releases(self, package):
        return None

    def package_version_daily(self, package):
        return None

    def data_quality(self, start, end):
        return None

    def model_runs(self):
        return None

    def archive_share(self):
        pkg = self.log[self.log["package_name"].notna() & (self.log["status"] < 400)]
        return pd.DataFrame({"kind": ["Current version", "Archived version"],
                             "downloads": [(pkg["request_type"] == "Package file").sum(),
                                           (pkg["request_type"] == "Archive").sum()]})


# ---------------------------------------------------------------------------------------------
# Cassandra source
# ---------------------------------------------------------------------------------------------

class CassandraSource(Source):
    def __init__(self, session):
        super().__init__(f"Cassandra · {KEYSPACE}", False)
        self.s = session
        self._memo = {}

    def _cached(self, key, load):
        """Keeps the result of a large read for BATCH_TTL_S; the batch views change once a day."""
        hit = self._memo.get(key)
        if hit is None or time.monotonic() - hit[0] > BATCH_TTL_S:
            value = load()
            if value is None:  # table not created yet: ask again next time
                return None
            hit = self._memo[key] = (time.monotonic(), value)
        return hit[1].copy()  # pages add columns to what they get

    def _df(self, cql: str, params=()) -> pd.DataFrame | None:
        from cassandra import InvalidRequest
        try:
            rows = self.s.execute(cql, params)
        except InvalidRequest:  # table not created yet
            return None
        df = pd.DataFrame(list(rows))
        for col in df.columns:  # cassandra.util.Date -> datetime.date
            if len(df) and type(df[col].iloc[0]).__name__ == "Date":
                df[col] = df[col].map(lambda d: d.date())
        return df

    @staticmethod
    def _days(start, end):
        return [start + timedelta(days=i) for i in range((end - start).days + 1)]

    def _per_day(self, table, start, end):
        frames = [self._df(f"SELECT * FROM {table} WHERE day = %s", (d,)) for d in self._days(start, end)]
        if any(f is None for f in frames):
            return None
        frames = [f for f in frames if not f.empty]
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    def freshness(self):
        # Every run rewrites all rows, so a few of them tell when it was; max() over the table times out.
        df = self._df("SELECT computed_at FROM batch_package_daily_downloads LIMIT 100")
        return None if df is None or df.empty else df["computed_at"].max()

    def date_bounds(self):
        end = now().date()
        return end - timedelta(days=89), end

    def package_daily(self, start, end):
        # Partitioned by package: a range over all packages is a scan, acceptable for a cached daily view.
        return self._cached(("package_daily", start, end), lambda: self._df(
            "SELECT * FROM batch_package_daily_downloads WHERE day >= %s AND day <= %s ALLOW FILTERING", (start, end)))

    def daily_totals(self, start, end):
        df = self._cached(("daily_totals", start, end), lambda: self._per_day("batch_daily_downloads", start, end))
        # Until the job has written the table: add the days up from the per-package rows (slow).
        return super().daily_totals(start, end) if df is None or df.empty else df.sort_values("day")

    def package_days(self, package, start, end):
        return self._df("SELECT * FROM batch_package_daily_downloads WHERE package_name = %s AND day >= %s AND day <= %s",
                        (package, start, end))

    def first_day(self, source):
        df = self._cached("quality_days", lambda: self._df("SELECT day, source FROM batch_data_quality"))
        if df is None or df.empty:
            return None
        days = df.loc[df["source"] == source, "day"]
        return None if days.empty else days.min()

    def _top_snapshot(self):
        # One snapshot (partition) per day; the newest is the current ranking of every package.
        snapshots = self._df("SELECT DISTINCT as_of FROM batch_top_packages")
        if snapshots is None or snapshots.empty:
            return None
        as_of = max(snapshots["as_of"])
        df = self._df("SELECT * FROM batch_top_packages WHERE as_of = %s", (as_of,))
        df.attrs["as_of"] = as_of
        return df

    def top_packages(self, window_days):
        df = self._cached("top_snapshot", self._top_snapshot)  # read once for every window
        if df is None:
            return None
        as_of = df.attrs["as_of"]
        rank = f"rank_{window_days}d"
        top = (df[df[rank].notna()]
               .rename(columns={f"downloads_{window_days}d": "downloads", f"unique_ips_{window_days}d": "unique_ips", rank: "rank"})
               [["rank", "package_name", "downloads", "unique_ips"]].sort_values("rank").reset_index(drop=True))
        top["rank"] = top["rank"].astype(int)
        top.attrs["as_of"] = as_of
        return top

    def package_trend(self, packages, end, days):
        frames = [self._df("SELECT package_name, day, downloads FROM batch_package_daily_downloads "
                           "WHERE package_name = %s AND day > %s AND day <= %s",
                           (p, end - timedelta(days=days), end)) for p in packages]
        if any(f is None for f in frames):
            return None
        frames = [f for f in frames if not f.empty]
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=["package_name", "day", "downloads"])

    def location_daily(self, start, end):
        return self._cached(("location", start, end),
                            lambda: self._per_day("batch_location_daily_downloads", start, end))

    def network_daily(self, start, end):
        return self._cached(("network", start, end),
                            lambda: self._per_day("batch_network_daily_downloads", start, end))

    # --- real time (rt_*, written by the speed layer): one partition per UTC day -------------
    def _recent(self, table, column, span: timedelta, newest_first=True):
        """The rows of the last `span` up to the dashboard's clock, by the timestamp column."""
        until = now().replace(tzinfo=None)
        since = until - span
        df = self._per_day(table, since.date(), until.date())
        if df is None or df.empty:
            return df
        df = df[(df[column] > since) & (df[column] <= until)]
        return df.sort_values(column, ascending=not newest_first).reset_index(drop=True)

    def rt_minute(self):
        return self._recent("rt_mirror_minute", "minute", timedelta(minutes=60), newest_first=False)

    def rt_today(self):
        """Requests and downloads counted by the speed layer since midnight; `until` is its newest minute, `newest` the
        time of the newest request counted (None in rows written before 2026-12-26)."""
        today = now().date()
        df = self._per_day("rt_mirror_minute", today, today)
        if df is None or df.empty:
            return None
        newest = df["updated_at"].max() if "updated_at" in df else None
        return {"day": today, "requests": int(df["requests"].sum()), "downloads": int(df["downloads"].sum()),
                "until": df["minute"].max(), "newest": None if pd.isna(newest) else newest}

    def rt_top_packages(self, window_min):
        df = self._df("SELECT * FROM rt_top_packages WHERE window = %s", (f"{window_min}m",))
        if df is None or df.empty:
            return df
        # A ranking with fewer packages than the one before leaves the old ranks behind; keep the newest window only.
        return df[df["updated_at"] == df["updated_at"].max()].sort_values("rank").reset_index(drop=True)

    def rt_surge_alerts(self):
        return self._recent("rt_surge_alerts", "detected_at", timedelta(days=7))

    def rt_github_releases(self):
        return self._recent("rt_github_releases", "event_ts", timedelta(hours=48))

    def rt_release_pulse(self):
        df = self._recent("rt_release_pulse", "release_ts", timedelta(days=7))
        if df is None or df.empty:
            return df
        return df.sort_values(["downloads_since", "release_ts"], ascending=False).reset_index(drop=True)

    def mirror_daily_requests(self, start, end):
        return self._per_day("batch_mirror_daily_requests", start, end)

    def mirror_hourly(self, start, end):
        df = self._per_day("batch_mirror_hourly", start, end)
        if df is None or df.empty:
            return df
        # The table has the UTC day and the hour of the day; pages use the hour as a timestamp.
        df["hour"] = (pd.to_datetime(df["day"]) + pd.to_timedelta(df["hour"], unit="h")).dt.tz_localize("UTC")
        return df.drop(columns="day").sort_values("hour").reset_index(drop=True)

    def heavy_clients(self):
        return self._df("SELECT * FROM batch_heavy_clients_daily WHERE day = %s",
                        (now().date() - timedelta(days=1),))

    def load_forecast(self):
        return self._df("SELECT * FROM batch_load_forecast WHERE forecast_date = %s", (now().date(),))

    def release_lag(self):
        return self._df("SELECT * FROM batch_release_lag LIMIT 5000")

    def package_releases(self, package):
        df = self._df("SELECT * FROM batch_release_lag WHERE package_name = %s", (package,))
        # No row means no column either; the pages filter by column, so give the empty frame its columns.
        if df is not None and df.empty:
            return pd.DataFrame(columns=["package_name", "release_ts", "tag", "source", "version", "repo_name",
                                         "peak_ts", "peak_downloads", "lag_hours", "downloads_7d", "computed_at"])
        return df

    def package_version_daily(self, package):
        return self._df("SELECT * FROM batch_package_version_daily WHERE package_name = %s", (package,))

    def data_quality(self, start, end):
        return self._per_day("batch_data_quality", start, end)

    def model_runs(self):
        return self._df("SELECT * FROM batch_model_runs LIMIT 100")

    def archive_share(self):
        """Served package files of the last 30 days, current versions against files under Archive/."""
        end = now().date()
        req = self._per_day("batch_mirror_daily_requests", end - timedelta(days=29), end)
        if req is None or req.empty:
            return None
        served = req[req["status_class"].isin(["2xx", "3xx"]) & req["request_type"].isin(["Package file", "Archive"])]
        by_type = served.groupby("request_type")["requests"].sum()
        return pd.DataFrame({"kind": ["Current version", "Archived version"],
                             "downloads": [int(by_type.get("Package file", 0)), int(by_type.get("Archive", 0))]})


@st.cache_resource(show_spinner=False)
def get_source() -> Source:
    hosts = os.environ.get("CASSANDRA_HOSTS", "").strip()
    if hosts and os.environ.get("DASHBOARD_SOURCE", "").lower() != "sample":
        try:
            from cassandra.cluster import Cluster
            from cassandra.query import dict_factory
            session = Cluster(hosts.split(","), port=int(os.environ.get("CASSANDRA_PORT", "9042")),
                              connect_timeout=5).connect(KEYSPACE)
            session.row_factory = dict_factory
            return CassandraSource(session)
        except Exception as exc:  # fall back to the sample, and say so on the page
            global CASSANDRA_ERROR
            CASSANDRA_ERROR = str(exc)
    return SampleSource()
