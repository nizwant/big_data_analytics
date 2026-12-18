"""Unit tests of the decision logic; no network, no Kafka. Run: python -m pytest src/healthcheck"""
import health as h
import pytest


def cfg(**kw):
    c = h.Config()
    for k, v in kw.items():
        setattr(c, k, v)
    return c


class FakeProbe:
    def __init__(self, brokers=3, partitions=None):
        self.b, self.p = brokers, partitions if partitions is not None else [("t", 0, 1, [1, 2, 3], [1, 2, 3])]

    def metadata(self, timeout):
        return {"brokers": self.b, "partitions": self.p}


def test_kafka_ok():
    assert h.check_kafka(cfg(expect_brokers=3, min_isr=2), FakeProbe())[0] == h.OK


def test_kafka_one_broker_down_warns():
    p = FakeProbe(2, [("t", 0, 2, [1, 2, 3], [2, 3])])
    assert h.check_kafka(cfg(expect_brokers=3, min_isr=2), p)[0] == h.WARN


def test_kafka_below_min_isr_fails():
    p = FakeProbe(1, [("t", 0, 3, [1, 2, 3], [3])])
    with pytest.raises(h.CheckFailed):
        h.check_kafka(cfg(expect_brokers=3, min_isr=2), p)


def test_kafka_leaderless_fails():
    with pytest.raises(h.CheckFailed):
        h.check_kafka(cfg(), FakeProbe(1, [("t", 0, -1, [1], [])]))


def test_kafka_unreachable_fails():
    class Boom:
        def metadata(self, timeout):
            raise RuntimeError("timed out")
    with pytest.raises(h.CheckFailed):
        h.check_kafka(cfg(), Boom())


def jobs(*states):
    return {"jobs": [{"state": s} for s in states]}


def fake_http(monkeypatch, mapping):
    def f(url, timeout):
        for key, val in mapping.items():
            if key in url:
                if isinstance(val, Exception):
                    raise val
                return val
        raise AssertionError(url)
    monkeypatch.setattr(h, "http_json", f)


@pytest.mark.parametrize("states,expected", [
    (["RUNNING"] * 3, h.OK),
    (["RUNNING"] * 3 + ["CANCELED", "FAILED"], h.OK),   # history does not count
    (["RUNNING"] * 4, h.WARN),                          # a job submitted twice
    (["RUNNING"] * 2 + ["RESTARTING"], "fail"),
    (["RUNNING"] * 2, "fail"),
])
def test_flink_jobs(monkeypatch, states, expected):
    fake_http(monkeypatch, {"/jobs/overview": jobs(*states), "/overview": {"taskmanagers": 1, "slots-available": 0}})
    c = cfg(expect_flink_jobs=3)
    if expected == "fail":
        with pytest.raises(h.CheckFailed):
            h.check_flink(c)
    else:
        assert h.check_flink(c)[0] == expected


@pytest.mark.parametrize("tms,expected", [(2, h.OK), (3, h.OK), (1, h.WARN), (0, "fail")])
def test_flink_taskmanagers(monkeypatch, tms, expected):
    fake_http(monkeypatch, {"/jobs/overview": jobs(*["RUNNING"] * 3), "/overview": {"taskmanagers": tms, "slots-available": 7}})
    c = cfg(expect_flink_jobs=3, expect_taskmanagers=2)
    if expected == "fail":
        with pytest.raises(h.CheckFailed):
            h.check_flink(c)
    else:
        status, detail = h.check_flink(c)
        assert status == expected and f"{tms}/2 TaskManagers" in detail


def test_hdfs(monkeypatch):
    def state(live, dead):
        return {"beans": [{"NumLiveDataNodes": live, "NumDeadDataNodes": dead}]}
    fake_http(monkeypatch, {"FSNamesystemState": state(3, 0), "NameNodeInfo": {"beans": [{"Safemode": ""}]}})
    assert h.check_hdfs(cfg(expect_datanodes=3))[0] == h.OK
    fake_http(monkeypatch, {"FSNamesystemState": state(2, 1), "NameNodeInfo": {"beans": [{"Safemode": ""}]}})
    assert h.check_hdfs(cfg(expect_datanodes=3))[0] == h.WARN
    fake_http(monkeypatch, {"FSNamesystemState": state(0, 3), "NameNodeInfo": {"beans": [{"Safemode": ""}]}})
    with pytest.raises(h.CheckFailed):
        h.check_hdfs(cfg(expect_datanodes=3))
    fake_http(monkeypatch, {"FSNamesystemState": state(3, 0), "NameNodeInfo": {"beans": [{"Safemode": "Safe mode is ON."}]}})
    with pytest.raises(h.CheckFailed):
        h.check_hdfs(cfg(expect_datanodes=3))


def test_spark(monkeypatch):
    fake_http(monkeypatch, {"/json/": {"status": "ALIVE", "aliveworkers": 1}})
    assert h.check_spark(cfg(expect_spark_workers=1))[0] == h.OK
    assert h.check_spark(cfg(expect_spark_workers=3))[0] == h.WARN
    fake_http(monkeypatch, {"/json/": {"status": "STANDBY", "aliveworkers": 0}})
    with pytest.raises(h.CheckFailed):
        h.check_spark(cfg())


def test_airflow(monkeypatch):
    ok = {"metadatabase": {"status": "healthy"}, "scheduler": {"status": "healthy"}, "triggerer": {"status": "healthy"}, "dag_processor": None}
    fake_http(monkeypatch, {"/monitor/health": ok})
    assert h.check_airflow(cfg())[0] == h.WARN       # a component that reports nothing is not healthy, but not down
    ok["dag_processor"] = {"status": "healthy"}
    assert h.check_airflow(cfg())[0] == h.OK
    ok["scheduler"] = {"status": "unhealthy"}
    with pytest.raises(h.CheckFailed):
        h.check_airflow(cfg())


def test_http_failure_is_fail(monkeypatch):
    fake_http(monkeypatch, {"/subjects": h.CheckFailed("refused")})
    with pytest.raises(h.CheckFailed):
        h.check_registry(cfg())


class Clock:
    t = 1000.0

    def __call__(self):
        return self.t


def test_freshness_grows_then_stalls():
    clk = Clock()
    f = h.Freshness(clk)
    f.update({"a": 10})
    clk.t += 100
    f.update({"a": 20})
    assert f.check("a", 600)[0] == h.OK
    clk.t += 601
    f.update({"a": 20})             # sampled again, same offset
    with pytest.raises(h.CheckFailed):
        f.check("a", 600)
    f.update({"a": 21})
    assert f.check("a", 600)[0] == h.OK


def test_freshness_not_sampled_yet_warns_then_fails():
    clk = Clock()
    f = h.Freshness(clk)
    assert f.check("a", 600)[0] == h.WARN
    clk.t += 601
    with pytest.raises(h.CheckFailed):
        f.check("a", 600)


def test_freshness_quiet_topic_right_after_start_is_ok():
    # The age counts from the start of this process, so a restart does not flag a slow topic at once.
    clk = Clock()
    f = h.Freshness(clk)
    f.update({"a": 5})
    clk.t += 300
    assert f.check("a", 600)[0] == h.OK


def make_health(results):
    c = cfg(skip={"kafka", "registry", "hdfs", "flink", "spark", "cassandra", "airflow", "mlflow", "dashboard"}, topics="")
    hh = h.Health(c, clock=Clock())
    hh.checks = lambda: results
    return hh


def test_overall_and_text():
    hh = make_health({"x": ("infra", lambda: (h.OK, "fine")), "y": ("infra", lambda: (h.WARN, "slow")),
                      "z": ("data", lambda: (_ for _ in ()).throw(h.CheckFailed("stalled")))})
    res = hh.run_all()
    assert h.overall(res) == h.FAIL
    worst, body = h.render_text({k: v for k, v in res.items() if v[0] == "infra"})
    assert worst == h.WARN and body.startswith("WARN y\n")
    worst, body = h.render_text({"x": res["x"]})
    assert body.splitlines()[0] == "OK"


def test_a_bug_in_a_check_fails_it_instead_of_crashing():
    hh = make_health({"x": ("infra", lambda: 1 / 0)})
    assert hh.run_all()["x"][1].status == h.FAIL


def test_skip_and_topic_limits():
    c = cfg(skip={"mlflow", "topic-b"}, topics="a:60,b:120")
    names = h.Health(c).checks().keys()
    assert "mlflow" not in names and "topic-a" in names and "topic-b" not in names
    assert c.topic_limits() == {"a": 60, "b": 120}


def test_http_status_codes_and_strict():
    import threading, urllib.error, urllib.request
    from http.server import ThreadingHTTPServer
    hh = make_health({"a": ("infra", lambda: (h.OK, "fine")), "w": ("infra", lambda: (h.WARN, "slow")),
                      "d": ("data", lambda: (h.OK, "growing"))})
    srv = ThreadingHTTPServer(("127.0.0.1", 0), h.make_handler(hh))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_port}"

    def get(path):
        try:
            with urllib.request.urlopen(base + path) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()
    assert get("/health")[0] == 200 and get("/health")[1].startswith("WARN w\n")
    assert get("/health?strict=1")[0] == 503
    assert get("/health/data") == (200, get("/health/data")[1]) and get("/health/data?strict=1")[0] == 200
    assert get("/live") == (200, "alive\n")
    assert get("/health/nope")[0] == 404
    srv.shutdown()
