"""Heavy-client definitions shared by the Spark jobs (and later Flink). Standard library only.

- Session: one IP's requests with gaps <= SESSION_GAP_S.
- Decision point: first request with >= DECISION_MIN_REQUESTS requests and age >= DECISION_MIN_AGE_S;
  a short install burst never reaches it.
- Label: >= LABEL_MIN_REQUESTS requests in >= LABEL_MIN_WINDOWS distinct WINDOW_S windows
  within LABEL_HORIZON_S of the start (sustained traffic).
- Features: only from requests up to the decision point.
"""

import math
import re
from datetime import datetime, timezone
from typing import NamedTuple, Optional, Sequence

SESSION_GAP_S = 1800
DECISION_MIN_REQUESTS = 3
DECISION_MIN_AGE_S = 300
LABEL_HORIZON_S = 3600
LABEL_MIN_REQUESTS = 10
LABEL_MIN_WINDOWS = 3
WINDOW_S = 300
# An install episode: at least INSTALL_MIN_FILES package files within INSTALL_WINDOW_S.
INSTALL_MIN_FILES = 5
INSTALL_WINDOW_S = 300

# Same pattern as PACKAGE_PATTERN in src/pyflink/cran_package_downloads.py.
PACKAGE_FILE = re.compile(r"^.*/([A-Za-z][A-Za-z0-9.]*)_([0-9][0-9.-]*)\.(tar\.gz|tgz|zip)$")
PACKAGE_INDEX = re.compile(r"/PACKAGES(\.rds|\.gz)?$")
# R itself: Windows installers, macOS .pkg files and source tarballs.
R_BASE = re.compile(r"^/(bin/windows/base/|bin/macosx/.*\.pkg$|src/base/)")
WEB_SUFFIXES = (".html", ".htm", ".css", ".js", ".ico", ".png", ".svg", ".jpg", ".gif", ".pdf")


class Request(NamedTuple):
    ts: float  # seconds since the epoch, UTC
    ip: str
    path: str
    protocol: str
    status: int
    bytes_sent: Optional[int]


def split_sessions(times: Sequence[float]) -> list:
    """Start index of every session in the sorted request times of one IP."""
    return [i for i in range(len(times)) if i == 0 or times[i] - times[i - 1] > SESSION_GAP_S]


def decision_index(times: Sequence[float]) -> Optional[int]:
    """Index of the request at which the session is scored, or None if it never is."""
    for i, t in enumerate(times):
        age = t - times[0]
        if age >= LABEL_HORIZON_S:
            return None
        if i + 1 >= DECISION_MIN_REQUESTS and age >= DECISION_MIN_AGE_S:
            return i
    return None


def is_heavy(times: Sequence[float]) -> bool:
    """The label: sustained traffic within the horizon. Needs the whole first hour."""
    in_horizon = [t - times[0] for t in times if t - times[0] < LABEL_HORIZON_S]
    windows = {int(age // WINDOW_S) for age in in_horizon}
    return len(in_horizon) >= LABEL_MIN_REQUESTS and len(windows) >= LABEL_MIN_WINDOWS


def install_episodes(times: Sequence[float]) -> list:
    """(first, last) indices of install episodes in the sorted times of package files."""
    episodes, i = [], 0
    while i < len(times):
        j = i
        while j + 1 < len(times) and times[j + 1] - times[i] <= INSTALL_WINDOW_S:
            j += 1
        if j - i + 1 >= INSTALL_MIN_FILES:
            episodes.append((i, j))
            i = j + 1
        else:
            i += 1
    return episodes


def target_system(path: str) -> Optional[str]:
    """As in src/pyflink/cran_package_downloads.py; None for anything else."""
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


def is_web(path: str) -> bool:
    return path.startswith("/web/") or path.lower().endswith(WEB_SUFFIXES)


FEATURES = (
    "log_n_requests",
    "log_age_s",
    "log_rate_per_min",
    "log_min_gap_s",
    "log_mean_gap_s",
    "log_distinct_packages",
    "share_package_files",
    "share_source",
    "share_windows",
    "share_macos",
    "share_index",
    "share_archive",
    "share_web",
    "share_root",
    "share_r_base",
    "share_client_error",
    "share_not_modified",
    "share_partial",
    "share_repeated_paths",
    "log_bytes_total",
    "log_bytes_max",
    "install_episodes",
    "share_in_installs",
    "share_http2",
    "is_ipv6",
    "hour_sin",
    "hour_cos",
    "is_weekend",
)


def features(requests: Sequence[Request]) -> dict:
    """Features from the requests up to the decision point; counts and bytes are log1p."""
    n = len(requests)
    times = [r.ts for r in requests]
    gaps = [b - a for a, b in zip(times, times[1:])] or [0.0]
    age = times[-1] - times[0]
    paths = [r.path for r in requests]
    systems = [target_system(p) for p in paths]
    package_times = [r.ts for r, s in zip(requests, systems) if s is not None]
    episodes = install_episodes(package_times)
    sizes = [r.bytes_sent or 0 for r in requests]
    start = datetime.fromtimestamp(times[0], tz=timezone.utc)
    hour = start.hour + start.minute / 60

    def share(flags):
        return sum(1 for f in flags if f) / n

    return {
        "log_n_requests": math.log1p(n),
        "log_age_s": math.log1p(age),
        "log_rate_per_min": math.log1p(n / max(age / 60, 1.0)),
        "log_min_gap_s": math.log1p(min(gaps)),
        "log_mean_gap_s": math.log1p(sum(gaps) / len(gaps)),
        "log_distinct_packages": math.log1p(
            len({PACKAGE_FILE.match(p).group(1) for p, s in zip(paths, systems) if s is not None})
        ),
        "share_package_files": share(s is not None for s in systems),
        "share_source": share(s == "source" for s in systems),
        "share_windows": share(s == "windows" for s in systems),
        "share_macos": share(s == "macos" for s in systems),
        "share_index": share(PACKAGE_INDEX.search(p) for p in paths),
        "share_archive": share("/Archive/" in p for p in paths),
        "share_web": share(is_web(p) for p in paths),
        "share_root": share(p == "/" for p in paths),
        "share_r_base": share(R_BASE.match(p) for p in paths),
        "share_client_error": share(400 <= r.status < 500 for r in requests),
        "share_not_modified": share(r.status == 304 for r in requests),
        "share_partial": share(r.status == 206 for r in requests),
        "share_repeated_paths": 1 - len(set(paths)) / n,
        "log_bytes_total": math.log1p(sum(sizes)),
        "log_bytes_max": math.log1p(max(sizes)),
        "install_episodes": float(len(episodes)),
        "share_in_installs": sum(j - i + 1 for i, j in episodes) / n,
        "share_http2": share(r.protocol.upper().startswith("HTTP/2") for r in requests),
        "is_ipv6": 1.0 if ":" in requests[0].ip else 0.0,
        "hour_sin": math.sin(2 * math.pi * hour / 24),
        "hour_cos": math.cos(2 * math.pi * hour / 24),
        "is_weekend": 1.0 if start.weekday() >= 5 else 0.0,
    }


def session_example(requests: Sequence[Request]) -> Optional[tuple]:
    """(decision ts, features, label), or None if never scored. Pass only sessions whose horizon has elapsed."""
    times = [r.ts for r in requests]
    i = decision_index(times)
    if i is None:
        return None
    return times[i], features(requests[: i + 1]), is_heavy(times)
