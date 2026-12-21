"""Health endpoint of the stack, one HTTP port, for Uptime Kuma (or any HTTP monitor).

It only reads: it asks the services their own status APIs (and the Kafka metadata), and keeps no state
except the offsets it samples to see whether data still arrives. No Docker socket, no credentials.

  GET /health           infrastructure only: Kafka, Schema Registry, HDFS, Flink, Spark, Cassandra, Airflow, MLflow,
                        the dashboard
  GET /health/data      data is flowing: the offset of each topic in HEALTH_TOPICS still grows
  GET /health/all       both
  GET /health/<name>    one check, e.g. /health/kafka or /health/hdfs
  GET /status           everything as JSON, with the detail and timing of every check
  GET /live             200 as long as this process runs (the container's own health check)

Answer: 200 and the first line `OK` when everything checked is fine, 200 and `WARN ...` when it works but
is degraded (a broker, DataNode or TaskManager missing, a partition below its replica count, a duplicate Flink job), 503
and `FAIL ...` when something is down. Add `?strict=1` to answer 503 on WARN too. In Uptime Kuma: an HTTP
monitor on /health alerts on FAIL only; one on /health?strict=1 also alerts when something is degraded.

Settings: environment variables, see Config. Everything is read from inside the Docker network.
"""

import json
import os
import socket
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

OK, WARN, FAIL = "ok", "warn", "fail"
RANK = {OK: 0, WARN: 1, FAIL: 2}


def _env(name, default):
    return os.environ.get(name, default)


@dataclass
class Config:
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"))
    expect_brokers: int = field(default_factory=lambda: int(_env("HEALTH_EXPECT_BROKERS", "1")))
    min_isr: int = field(default_factory=lambda: int(_env("HEALTH_MIN_ISR", "1")))
    registry_url: str = field(default_factory=lambda: _env("HEALTH_REGISTRY_URL", "http://schema-registry:8081"))
    hdfs_url: str = field(default_factory=lambda: _env("HEALTH_HDFS_URL", "http://namenode:9870"))
    expect_datanodes: int = field(default_factory=lambda: int(_env("HEALTH_EXPECT_DATANODES", "1")))
    flink_url: str = field(default_factory=lambda: _env("HEALTH_FLINK_URL", "http://jobmanager:8081"))
    expect_flink_jobs: int = field(default_factory=lambda: int(_env("HEALTH_EXPECT_FLINK_JOBS", "3")))
    expect_taskmanagers: int = field(default_factory=lambda: int(_env("HEALTH_EXPECT_TASKMANAGERS", "1")))
    spark_url: str = field(default_factory=lambda: _env("HEALTH_SPARK_URL", "http://spark-master:8080"))
    expect_spark_workers: int = field(default_factory=lambda: int(_env("HEALTH_EXPECT_SPARK_WORKERS", "1")))
    cassandra: str = field(default_factory=lambda: _env("HEALTH_CASSANDRA", "cassandra:9042"))
    airflow_url: str = field(default_factory=lambda: _env("HEALTH_AIRFLOW_URL", "http://airflow:8080"))
    mlflow_url: str = field(default_factory=lambda: _env("HEALTH_MLFLOW_URL", "http://mlflow:5000"))
    dashboard_url: str = field(default_factory=lambda: _env("HEALTH_DASHBOARD_URL", "http://dashboard:8501"))
    # Checks left out (not deployed in this environment), comma separated names.
    skip: set = field(default_factory=lambda: {s.strip() for s in _env("HEALTH_SKIP", "").split(",") if s.strip()})
    # topic:seconds, comma separated. The data check fails when the topic's offset has not grown for that long.
    topics: str = field(default_factory=lambda: _env(
        "HEALTH_TOPICS",
        "cran_mirror_logs:600,cran_mirror_logs_clean:600,cran_mirror_package_downloads:900,"
        "github_repo_updates:1800,github_repo_updates_clean:1800"))
    timeout_s: float = field(default_factory=lambda: float(_env("HEALTH_TIMEOUT_S", "5")))
    cache_s: float = field(default_factory=lambda: float(_env("HEALTH_CACHE_S", "5")))
    sample_every_s: float = field(default_factory=lambda: float(_env("HEALTH_SAMPLE_EVERY_S", "30")))

    def topic_limits(self):
        out = {}
        for item in self.topics.split(","):
            if item.strip():
                name, _, secs = item.strip().partition(":")
                out[name] = int(secs or 600)
        return out


@dataclass
class Result:
    status: str
    detail: str
    ms: int = 0


class CheckFailed(Exception):
    """A check that cannot run at all (service unreachable, bad answer): the status is FAIL."""


# ---- small helpers: HTTP and TCP, replaced in the tests ----

def http_json(url, timeout):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raise CheckFailed(f"HTTP {e.code} from {url}") from None
    except Exception as e:  # connection refused, timeout, bad JSON
        raise CheckFailed(f"{type(e).__name__}: {e}"[:160]) from None


def tcp_connect(hostport, timeout):
    host, _, port = hostport.rpartition(":")
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except OSError as e:
        raise CheckFailed(f"{hostport}: {e}"[:160]) from None


# ---- the checks; each returns (status, detail) or raises CheckFailed ----

def check_kafka(cfg, probe):
    try:
        md = probe.metadata(cfg.timeout_s)
    except Exception as e:
        raise CheckFailed(f"no metadata: {type(e).__name__}: {e}"[:160]) from None
    brokers = md["brokers"]
    below_min = [(t, p) for t, p, leader, replicas, isr in md["partitions"] if len(isr) < cfg.min_isr]
    leaderless = [(t, p) for t, p, leader, replicas, isr in md["partitions"] if leader < 0]
    under = [(t, p) for t, p, leader, replicas, isr in md["partitions"] if len(isr) < len(replicas)]
    detail = f"{brokers}/{cfg.expect_brokers} brokers, {len(under)} under-replicated partitions"
    if brokers < cfg.min_isr or below_min or leaderless:
        raise CheckFailed(detail + f", {len(below_min)} below min ISR {cfg.min_isr}, {len(leaderless)} without leader")
    if brokers < cfg.expect_brokers or under:
        return WARN, detail
    return OK, detail


def check_registry(cfg):
    subjects = http_json(f"{cfg.registry_url}/subjects", cfg.timeout_s)
    return (OK if subjects else WARN), f"{len(subjects)} subjects"


def check_hdfs(cfg):
    base = f"{cfg.hdfs_url}/jmx?qry=Hadoop:service=NameNode,name="
    state = http_json(base + "FSNamesystemState", cfg.timeout_s)["beans"][0]
    info = http_json(base + "NameNodeInfo", cfg.timeout_s)["beans"][0]
    live, dead = state.get("NumLiveDataNodes", 0), state.get("NumDeadDataNodes", 0)
    detail = f"{live}/{cfg.expect_datanodes} DataNodes live, {dead} dead"
    if info.get("Safemode"):
        raise CheckFailed(f"NameNode in safe mode ({info['Safemode'][:60]}); {detail}")
    if live < 1:
        raise CheckFailed(detail)
    return (WARN if live < cfg.expect_datanodes or dead else OK), detail


def check_flink(cfg):
    overview = http_json(f"{cfg.flink_url}/overview", cfg.timeout_s)
    jobs = http_json(f"{cfg.flink_url}/jobs/overview", cfg.timeout_s)["jobs"]
    running = sum(1 for j in jobs if j["state"] == "RUNNING")
    troubled = sum(1 for j in jobs if j["state"] in ("RESTARTING", "FAILING", "RECONCILING"))
    tms = overview.get("taskmanagers", 0)
    detail = (f"{running}/{cfg.expect_flink_jobs} jobs running, {tms}/{cfg.expect_taskmanagers} TaskManagers, "
              f"{overview.get('slots-available', '?')} free slots")
    if tms < 1 or running < cfg.expect_flink_jobs:
        raise CheckFailed(detail + (f", {troubled} restarting" if troubled else ""))
    # Finished, failed and cancelled jobs stay in the list as history; only live ones count.
    if running > cfg.expect_flink_jobs:
        return WARN, detail + " (more than expected: a job submitted twice?)"
    # A missing TaskManager is a WARN while the jobs still fit on the others.
    return (WARN if troubled or tms < cfg.expect_taskmanagers else OK), detail + (f", {troubled} restarting" if troubled else "")


def check_spark(cfg):
    m = http_json(f"{cfg.spark_url}/json/", cfg.timeout_s)
    alive = m.get("aliveworkers", 0)
    detail = f"master {m.get('status')}, {alive}/{cfg.expect_spark_workers} workers alive"
    if m.get("status") != "ALIVE" or alive < 1:
        raise CheckFailed(detail)
    return (WARN if alive < cfg.expect_spark_workers else OK), detail


def check_cassandra(cfg):
    tcp_connect(cfg.cassandra, cfg.timeout_s)
    return OK, f"{cfg.cassandra} accepts connections"


def check_airflow(cfg):
    h = http_json(f"{cfg.airflow_url}/api/v2/monitor/health", cfg.timeout_s)
    parts = {k: (v or {}).get("status") for k, v in h.items()}
    bad_core = [k for k in ("metadatabase", "scheduler") if parts.get(k) != "healthy"]
    bad_other = [k for k, s in parts.items() if s != "healthy" and k not in bad_core]
    if bad_core:
        raise CheckFailed("not healthy: " + ", ".join(bad_core))
    return (WARN if bad_other else OK), ("not healthy: " + ", ".join(bad_other) if bad_other else "scheduler, database, processor, triggerer healthy")


def check_mlflow(cfg):
    # Queries the database; /health alone answers 200 even with Postgres down.
    http_json(f"{cfg.mlflow_url}/api/2.0/mlflow/experiments/search?max_results=1", cfg.timeout_s)
    return OK, "tracking server and database answer"


def check_dashboard(cfg):
    # Streamlit's own health route: the server runs; it does not query Cassandra.
    url = f"{cfg.dashboard_url.rstrip('/')}/_stcore/health"
    try:
        with urllib.request.urlopen(url, timeout=cfg.timeout_s) as r:
            body = r.read(64).decode("utf-8", "replace").strip()
    except Exception as e:  # connection refused, timeout, HTTP error
        raise CheckFailed(f"{type(e).__name__}: {e}"[:160]) from None
    if body != "ok":
        raise CheckFailed(f"unexpected answer {body!r}"[:160])
    return OK, "Streamlit server answers"


# ---- data freshness: does the end offset of a topic still grow? ----

class Freshness:
    """Remembers, per topic, the last total end offset and when it last changed."""

    def __init__(self, clock=time.time):
        self.clock = clock
        self.started = clock()
        self.state = {}  # topic -> (total offset, time of the last change)
        self.error = None

    def update(self, offsets):
        now = self.clock()
        for topic, total in offsets.items():
            old = self.state.get(topic)
            if old is None or total != old[0]:
                self.state[topic] = (total, now)

    def check(self, topic, max_age_s):
        now = self.clock()
        if topic not in self.state:
            if now - self.started > max_age_s:
                raise CheckFailed(f"topic not readable for {int(now - self.started)} s" + (f" ({self.error})" if self.error else ""))
            return WARN, "not sampled yet"
        total, changed = self.state[topic]
        age = now - max(changed, self.started)
        detail = f"{total} messages, last growth {int(age)} s ago (limit {max_age_s} s)"
        if age > max_age_s:
            raise CheckFailed(detail)
        return OK, detail


# ---- the Kafka client (imported only when it is used, so the tests need no librdkafka) ----

class KafkaProbe:
    def __init__(self, bootstrap):
        from confluent_kafka import Consumer
        # Never subscribes and never commits: only metadata and watermark calls.
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap, "group.id": "health-probe", "enable.auto.commit": False,
            "socket.timeout.ms": 5000, "metadata.max.age.ms": 30000,
        })

    def metadata(self, timeout):
        md = self.consumer.list_topics(timeout=timeout)
        parts = [(t, p.id, p.leader, list(p.replicas), list(p.isrs))
                 for t, tm in md.topics.items() for p in tm.partitions.values()]
        return {"brokers": len(md.brokers), "partitions": parts}

    def end_offsets(self, topics, timeout):
        from confluent_kafka import TopicPartition
        out = {}
        for topic in topics:
            tm = self.consumer.list_topics(topic, timeout=timeout).topics.get(topic)
            if tm is None or tm.error is not None:
                continue
            out[topic] = sum(self.consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout)[1]
                             for p in tm.partitions)
        return out


# ---- running the checks ----

class Health:
    def __init__(self, cfg, probe=None, sample_probe=None, clock=time.time):
        self.cfg, self.clock = cfg, clock
        self.probe = probe
        self.sample_probe = sample_probe
        self.freshness = Freshness(clock)
        self.cache = None  # (time, results)
        self.lock = threading.Lock()
        self.pool = ThreadPoolExecutor(max_workers=12)

    def checks(self):
        """name -> (group, function)."""
        c = self.cfg
        infra = {
            "kafka": lambda: check_kafka(c, self.probe),
            "registry": lambda: check_registry(c),
            "hdfs": lambda: check_hdfs(c),
            "flink": lambda: check_flink(c),
            "spark": lambda: check_spark(c),
            "cassandra": lambda: check_cassandra(c),
            "airflow": lambda: check_airflow(c),
            "mlflow": lambda: check_mlflow(c),
            "dashboard": lambda: check_dashboard(c),
        }
        out = {n: ("infra", f) for n, f in infra.items() if n not in c.skip}
        for topic, limit in c.topic_limits().items():
            name = f"topic-{topic}"
            if name not in c.skip:
                out[name] = ("data", lambda t=topic, l=limit: self.freshness.check(t, l))
        return out

    def _run(self, fn):
        t0 = time.time()
        try:
            status, detail = fn()
        except CheckFailed as e:
            status, detail = FAIL, str(e)
        except Exception as e:  # a bug in a check must not take the endpoint down
            status, detail = FAIL, f"check error: {type(e).__name__}: {e}"[:160]
        return Result(status, detail, int((time.time() - t0) * 1000))

    def run_all(self):
        with self.lock:
            now = self.clock()
            if self.cache and now - self.cache[0] < self.cfg.cache_s:
                return self.cache[1]
            checks = self.checks()
            futures = {n: self.pool.submit(self._run, f) for n, (g, f) in checks.items()}
            results = {n: (checks[n][0], futures[n].result()) for n in checks}
            self.cache = (now, results)
            return results

    def sample_loop(self):
        topics = list(self.cfg.topic_limits())
        while True:
            try:
                self.freshness.update(self.sample_probe.end_offsets(topics, self.cfg.timeout_s))
                self.freshness.error = None
            except Exception as e:
                self.freshness.error = f"{type(e).__name__}: {e}"[:100]
            time.sleep(self.cfg.sample_every_s)


def overall(results):
    worst = max((r.status for _, r in results.values()), key=RANK.get, default=OK)
    return worst


def render_text(results):
    worst = overall(results)
    head = {OK: "OK", WARN: "WARN", FAIL: "FAIL"}[worst]
    bad = [n for n, (_, r) in results.items() if r.status != OK]
    lines = [head + (" " + ", ".join(bad) if bad else "")]
    lines += [f"{n}: {r.status} - {r.detail} ({r.ms} ms)" for n, (_, r) in sorted(results.items())]
    return worst, "\n".join(lines) + "\n"


def make_handler(health):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, code, body, ctype="text/plain; charset=utf-8"):
            data = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):  # noqa: N802
            path, _, query = self.path.partition("?")
            path = path.rstrip("/") or "/"
            strict = "strict=1" in query.split("&")
            bad = (FAIL, WARN) if strict else (FAIL,)
            if path == "/live":
                return self._send(200, "alive\n")
            if path == "/status":
                res = health.run_all()
                worst = overall(res)
                body = json.dumps({"status": worst, "checks": {n: {"group": g, "status": r.status, "detail": r.detail, "ms": r.ms}
                                                              for n, (g, r) in res.items()}}, indent=2)
                return self._send(503 if worst in bad else 200, body + "\n", "application/json")
            if path == "/health" or path.startswith("/health/"):
                what = path[len("/health/"):] if path != "/health" else "infra"
                res = health.run_all()
                if what in ("infra", "data"):
                    res = {n: v for n, v in res.items() if v[0] == what}
                elif what != "all":
                    if what not in res:
                        return self._send(404, f"unknown check {what!r}; known: infra, data, all, " + ", ".join(sorted(res)) + "\n")
                    res = {what: res[what]}
                worst, body = render_text(res)
                return self._send(503 if worst in bad else 200, body)
            return self._send(404, "try /health, /health/data, /health/all, /health/<name>, /status\n")

        def log_message(self, *args):  # monitors poll every few seconds; keep the log for errors
            pass

    return Handler


def main():
    cfg = Config()
    health = Health(cfg, probe=KafkaProbe(cfg.kafka_bootstrap), sample_probe=KafkaProbe(cfg.kafka_bootstrap))
    threading.Thread(target=health.sample_loop, daemon=True).start()
    port = int(_env("HEALTH_PORT", "8099"))
    print(f"health endpoint on :{port}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), make_handler(health)).serve_forever()


if __name__ == "__main__":
    main()
