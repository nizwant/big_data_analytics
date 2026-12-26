"""Test data and checks for the minute job, run by run_test.sh inside the test network.

    check.py history   sends the sample hour, moved to 80 to 20 minutes ago
    check.py live      sends 5 requests a second for LIVE_S seconds, and 10 late ones, and measures how long each
                       takes to appear in the table
    check.py compare   compares every row of the table with counts made here, from the records sent
    check.py rewritten T  waits until every row of the last 55 minutes was written after T (epoch seconds)

The expected counts are made in plain Python from the sent records (sent.jsonl), without Flink. The Kafka timestamp of a
record is its event time plus 2 s, as if the ingest jobs had just written it.
"""

import json
import random
import re
import struct
import sys
import time
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from io import BytesIO

import fastavro
from cassandra.cluster import Cluster
from confluent_kafka import Producer

SENT = "/tmp/sent.jsonl"
LIVE_S = 40
LOGS, DOWNLOADS = "cran_mirror_logs_clean", "cran_mirror_package_downloads"
LINE = re.compile(r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) (\S+)" (\d{3}) (\S+)')
PACKAGE = re.compile(r"^.*/([A-Za-z][A-Za-z0-9.]*)_([0-9][0-9.-]*)\.(tar\.gz|tgz|zip)$")
random.seed(1)


class Sender:
    def __init__(self):
        self.producer = Producer({"bootstrap.servers": "kafka:19092", "linger.ms": 5})
        self.log = open(SENT, "a")
        self.schemas = {}
        for topic in (LOGS, DOWNLOADS):
            url = f"http://schema-registry:8081/subjects/{topic}-value/versions/latest"
            schema_id = json.load(urllib.request.urlopen(url))["id"]
            self.schemas[topic] = (schema_id, fastavro.parse_schema(json.load(open(f"/schemas/{topic}.avsc"))))

    def write(self, topic, record, kafka_ts):
        schema_id, schema = self.schemas[topic]
        out = BytesIO(struct.pack(">bI", 0, schema_id))
        out.seek(5)
        fastavro.schemaless_writer(out, schema, record)
        self.producer.produce(topic, out.getvalue(), partition=random.randrange(3), timestamp=int(kafka_ts * 1000))
        self.producer.poll(0)

    def request(self, ts, ip, path, status, size, kafka_ts=None):
        """One request, and its download if it is for a package file, as the two ingest jobs write them."""
        kafka_ts = kafka_ts or ts + 2
        ms = int(ts * 1000)
        when = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=ms)  # exact, as Avro stores it
        base = {"event_ts": when, "arrival_ts": when, "ip": ip, "http_method": "GET"}
        self.write(LOGS, {**base, "path": path, "protocol": "HTTP/1.1", "status": status, "bytes_sent": size}, kafka_ts)
        m = PACKAGE.match(path)
        if m:
            self.write(DOWNLOADS, {**base, "package_name": m[1], "package_version": m[2], "artifact_type": m[3],
                                   "target_system": "source", "outcome": "SUCCESS" if status < 400 else "FAILURE"}, kafka_ts)
        self.log.write(json.dumps([ms, ip, bool(m) and status < 400, status, size or 0]) + "\n")

    def close(self):
        self.producer.flush()
        self.log.close()


def table():
    session = Cluster(["cassandra"]).connect("cran_analytics")
    today = datetime.now(timezone.utc).date()
    return session, [today - timedelta(days=1), today]


def history():
    lines = [m for m in map(LINE.match, open("/data/cran_logs_1h.txt")) if m]
    times = [datetime.strptime(m[2], "%d/%b/%Y:%H:%M:%S %z").timestamp() for m in lines]
    shift = time.time() - 80 * 60 - min(times)
    rows = list(zip(times, lines))
    sender = Sender()
    # Neighbours swap places, so the records are out of order.
    for ts, m in sorted(rows, key=lambda r: r[0] + random.uniform(0, 5)):
        sender.request(ts + shift, m[1], m[4], int(m[6]), None if m[7] == "-" else int(m[7]))
    sender.close()
    print(f"sent {len(rows)} requests of the sample hour")


def live():
    session, _ = table()
    query = session.prepare("SELECT requests FROM rt_mirror_minute WHERE day = ? AND minute = ?")
    sender = Sender()
    sent, seen = defaultdict(list), defaultdict(int)
    delays = []

    def poll():
        for minute, times in sent.items():
            if seen[minute] < len(times):
                row = session.execute(query, (minute.date(), minute.replace(tzinfo=None))).one()
                count = row.requests if row else 0
                delays.extend(time.time() - t for t in times[seen[minute]:count])
                seen[minute] = max(seen[minute], count)

    start = time.time()
    n = 0
    while time.time() < start + LIVE_S:
        now = time.time()
        sender.request(now, f"203.0.113.{n % 50}", f"/src/contrib/pkg{n % 7}_1.0.{n % 3}.tar.gz", 404 if n % 10 == 0 else 200, 1000, now)
        sent[datetime.fromtimestamp(now // 60 * 60, timezone.utc)].append(now)
        if n % 20 == 0:  # late: the minute they belong to was counted long ago
            sender.request(now - 1800, f"203.0.113.{200 + n % 50}", "/src/contrib/PACKAGES.gz", 200, 10, now)
        n += 1
        while time.time() < start + n / 5:
            poll()
            time.sleep(0.05)
    sender.close()
    deadline = time.time() + 20
    while sum(seen.values()) < n and time.time() < deadline:
        poll()
        time.sleep(0.05)
    delays.sort()
    if len(delays) != n:
        sys.exit(f"FAILED: only {len(delays)} of {n} live requests appeared in the table")
    pick = lambda q: delays[min(int(q * n), n - 1)]
    print(f"clean topic to table, {n} requests: median {pick(.5):.1f} s, p90 {pick(.9):.1f} s, max {delays[-1]:.1f} s")
    if pick(.9) > 5:
        sys.exit("FAILED: p90 above 5 s")


def expected():
    minutes = defaultdict(lambda: {"requests": 0, "downloads": 0, "bytes_sent": 0, "errors_4xx": 0, "errors_5xx": 0,
                                   "ips": set(), "updated": 0})
    for line in open(SENT):
        ts, ip, download, status, size = json.loads(line)
        row = minutes[datetime.fromtimestamp(ts // 60000 * 60, timezone.utc).replace(tzinfo=None)]
        row["requests"] += 1
        row["downloads"] += download
        row["bytes_sent"] += size
        row["errors_4xx"] += 400 <= status < 500
        row["errors_5xx"] += status >= 500
        row["ips"].add(ip)
        row["updated"] = max(row["updated"], ts)
    return {m: (r["requests"], r["downloads"], r["bytes_sent"], r["errors_4xx"], r["errors_5xx"], len(r["ips"]),
                datetime(1970, 1, 1) + timedelta(milliseconds=r["updated"])) for m, r in minutes.items()}


def compare():
    session, days = table()
    want = expected()
    deadline = time.time() + 30
    while True:
        got = {r.minute: (r.requests, r.downloads, r.bytes_sent, r.errors_4xx, r.errors_5xx, r.unique_ips, r.updated_at)
               for d in days for r in session.execute("SELECT * FROM rt_mirror_minute WHERE day = %s", (d,))}
        first = min(got) if got else None
        wrong = [m for m in want if first and m >= first and got.get(m) != want[m]] + [m for m in got if m not in want]
        if (got and not wrong) or time.time() > deadline:
            break
        time.sleep(1)
    if not got or wrong:
        for m in sorted(wrong)[:5]:
            print(f"  {m}: table {got.get(m)}, expected {want.get(m)}")
        sys.exit(f"FAILED: {len(wrong)} of {len(got)} minutes differ")
    skipped = [m for m in want if m < first]
    print(f"{len(got)} minutes from {first:%H:%M} equal the independent count in all 7 columns "
          f"({sum(r[0] for r in got.values())} requests, {sum(r[1] for r in got.values())} downloads); "
          f"{len(skipped)} earlier minutes left alone")
    if not skipped:
        sys.exit("FAILED: the partly read first minute was written")


def rewritten():
    session, days = table()
    since, recent = int(sys.argv[2]), datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=55)
    for _ in range(60):
        rows = [r for d in days for r in session.execute(
            "SELECT minute, WRITETIME(requests) AS at FROM rt_mirror_minute WHERE day = %s", (d,)) if r.minute >= recent]
        old = [r for r in rows if r.at / 1e6 < since]
        if rows and not old:
            print(f"the new copy of the job wrote {len(rows)} minutes again")
            return
        time.sleep(1)
    sys.exit(f"FAILED: {len(old)} of {len(rows)} minutes were not written again")


{"history": history, "live": live, "compare": compare, "rewritten": rewritten}[sys.argv[1]]()
