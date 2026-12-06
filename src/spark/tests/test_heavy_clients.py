"""Unit tests of the shared heavy-client definitions (pure Python, no Spark).

Run: cd src/spark && python -m pytest
"""

import math

import heavy_clients as hc
from heavy_clients import Request

T0 = 1_764_460_800.0  # 2025-11-30 00:00:00 UTC, a Sunday


def req(offset, path="/src/contrib/pkg_1.0.tar.gz", ip="1.2.3.4", status=200, size=1000, protocol="HTTP/1.1"):
    return Request(T0 + offset, ip, path, protocol, status, size)


def test_split_sessions_gap_boundary():
    times = [0, 1800, 3601, 3602]
    assert hc.split_sessions(times) == [0, 2]


def test_burst_within_min_age_is_never_scored():
    assert hc.decision_index([0, 10, 20, 30, 299]) is None


def test_decision_at_first_request_meeting_both_conditions():
    assert hc.decision_index([0, 10, 300]) == 2
    assert hc.decision_index([0, 400, 410]) == 2
    assert hc.decision_index([0, 10, 20, 299, 301]) == 4


def test_no_decision_once_horizon_has_passed():
    assert hc.decision_index([0, 3600, 3601]) is None


def test_label_needs_spread_over_windows():
    assert not hc.is_heavy([i for i in range(10)])  # one burst, one window
    assert hc.is_heavy([0, 1, 2, 3, 300, 301, 302, 600, 601, 602])
    assert not hc.is_heavy([0, 1, 2, 300, 301, 302, 600, 601, 602])  # 9 requests


def test_label_ignores_requests_after_horizon():
    assert not hc.is_heavy([0, 1, 2, 3, 300, 301, 302, 600, 601, 3600])


def test_install_episodes():
    assert hc.install_episodes([0, 10, 20, 30, 40]) == [(0, 4)]
    assert hc.install_episodes([0, 10, 20, 30]) == []
    # 10 files, one a minute: the first 6 fit into 300 s, the remaining 4 do not.
    assert hc.install_episodes([60 * i for i in range(10)]) == [(0, 5)]


def test_target_system():
    assert hc.target_system("/src/contrib/ggplot2_3.5.1.tar.gz") == "source"
    assert hc.target_system("/src/contrib/Archive/ggplot2/ggplot2_3.4.0.tar.gz") == "source"
    assert hc.target_system("/bin/windows/contrib/4.5/ggplot2_3.5.1.zip") == "windows"
    assert hc.target_system("/bin/macosx/big-sur-arm64/contrib/4.5/ggplot2_3.5.1.tgz") == "macos"
    assert hc.target_system("/bin/windows/base/R-4.6.1-win.exe") is None
    assert hc.target_system("/web/packages/ggplot2/index.html") is None


def test_features_have_the_declared_names_in_order():
    f = hc.features([req(0), req(10), req(300)])
    assert tuple(f) == hc.FEATURES
    assert all(isinstance(v, float) and math.isfinite(v) for v in f.values())


def test_features_values():
    requests = [
        req(0, "/"),
        req(1, "/src/contrib/PACKAGES.rds"),
        req(2, "/bin/windows/base/R-4.6.1-win.exe", status=206, size=None),
        req(300, "/web/packages/x/index.html", status=404, ip="2001:db8::1", protocol="HTTP/2.0"),
    ]
    f = hc.features(requests)
    assert f["share_root"] == 0.25
    assert f["share_index"] == 0.25
    assert f["share_r_base"] == 0.25
    assert f["share_web"] == 0.25
    assert f["share_partial"] == 0.25
    assert f["share_client_error"] == 0.25
    assert f["share_http2"] == 0.25
    assert f["is_ipv6"] == 0.0  # taken from the first request
    assert f["log_n_requests"] == math.log1p(4)
    assert f["log_min_gap_s"] == math.log1p(1)
    assert f["is_weekend"] == 1.0
    assert f["hour_cos"] == 1.0


def test_install_features():
    requests = [req(i, f"/src/contrib/p{i}_1.0.tar.gz") for i in range(5)] + [req(300, "/")]
    f = hc.features(requests)
    assert f["install_episodes"] == 1.0
    assert f["share_in_installs"] == 5 / 6
    assert f["log_distinct_packages"] == math.log1p(5)
    assert f["share_source"] == 5 / 6


def test_session_example_uses_only_requests_up_to_the_decision():
    head = [req(0), req(10), req(300)]
    tail = [req(310 + 30 * i) for i in range(20)]
    light = hc.session_example(head)
    heavy = hc.session_example(head + tail)
    assert light[0] == heavy[0] == T0 + 300
    assert light[1] == heavy[1]
    assert (light[2], heavy[2]) == (False, True)


def test_session_example_none_for_a_burst():
    assert hc.session_example([req(i) for i in range(30)]) is None
