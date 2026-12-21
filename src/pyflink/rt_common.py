"""What the speed layer jobs (rt_*.py) share: the Kafka sources, the release view and the sink.

Settings (environment):
    KAFKA_TOPIC_PREFIX  put before the three clean topics; "replay_" reads replayed data
                        (deploy/replay_to_kafka.sh). Default: none, the live topics.
    CASSANDRA_KEYSPACE  keyspace of the rt_* tables (default cran_analytics).
    CASSANDRA_HOST      default cassandra.
    RT_STARTUP          "earliest" reads the topics from the start (replays). Default: from the time of
                        submission minus the job's lookback, which rebuilds its state after a restart.

Event time everywhere. The GitHub source's watermark is fetched_ts - 6 h: fetched_ts only says that
everything older than 6 h has arrived, the joins themselves run on event_ts (GitHub's time of the
event). That source must never get an idle timeout, or the temporal joins would stop waiting for it.
About 3% of releases arrive later than 6 h and are not matched (deliverables/Milestone_3_notes.md).
"""

import json
import os
import time

from pyflink.common import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

from kafka_options import source_options
from rt_sink import CassandraUpsert

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
TOPIC_PREFIX = os.environ.get("KAFKA_TOPIC_PREFIX", "")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
SCHEMA_DIR = os.environ.get("SCHEMA_DIR", "/opt/schemas")
KEYSPACE = os.environ.get("CASSANDRA_KEYSPACE", "cran_analytics")
CASSANDRA_HOST = os.environ.get("CASSANDRA_HOST", "cassandra")
STARTUP = os.environ.get("RT_STARTUP", "")
CHECKPOINT_INTERVAL_S = int(os.environ.get("CHECKPOINT_INTERVAL_S", "60"))

GITHUB_WATERMARK_DELAY_H = 6

# Topic (without prefix): columns, and the watermark of the event time column.
TOPICS = {
    "cran_mirror_logs_clean": (
        [("event_ts", "TIMESTAMP(3) NOT NULL"), ("arrival_ts", "TIMESTAMP(3) NOT NULL"), ("ip", "STRING NOT NULL"),
         ("http_method", "STRING NOT NULL"), ("path", "STRING NOT NULL"), ("protocol", "STRING NOT NULL"),
         ("status", "INT NOT NULL"), ("bytes_sent", "BIGINT")],
        "event_ts - INTERVAL '1' MINUTE",
    ),
    "cran_mirror_package_downloads": (
        [("event_ts", "TIMESTAMP(3) NOT NULL"), ("arrival_ts", "TIMESTAMP(3) NOT NULL"), ("ip", "STRING NOT NULL"),
         ("http_method", "STRING NOT NULL"), ("package_name", "STRING NOT NULL"),
         ("package_version", "STRING NOT NULL"), ("artifact_type", "STRING NOT NULL"),
         ("target_system", "STRING NOT NULL"), ("outcome", "STRING NOT NULL")],
        "event_ts - INTERVAL '1' MINUTE",
    ),
    "github_repo_updates_clean": (
        [("event_id", "STRING NOT NULL"), ("event_type", "STRING NOT NULL"), ("event_ts", "TIMESTAMP(3) NOT NULL"),
         ("fetched_ts", "TIMESTAMP(3) NOT NULL"), ("track", "STRING NOT NULL"), ("endpoint", "STRING NOT NULL"),
         ("repo_id", "BIGINT NOT NULL"), ("repo_name", "STRING NOT NULL"), ("actor_id", "BIGINT NOT NULL"),
         ("actor_login", "STRING NOT NULL"), ("org_login", "STRING"), ("packages", "ARRAY<STRING> NOT NULL"),
         ("ref", "STRING"), ("ref_type", "STRING"), ("release_tag", "STRING"), ("payload_json", "STRING NOT NULL")],
        f"fetched_ts - INTERVAL '{GITHUB_WATERMARK_DELAY_H}' HOUR",
    ),
}


class Job:
    """A speed layer job: the table environment, its sources and its Cassandra sinks."""

    def __init__(self, name: str, lookback_hours: int, config: dict | None = None):
        self.name = name
        # None when the topics are read from the start.
        self.start_ms = None if STARTUP == "earliest" else int((time.time() - lookback_hours * 3600) * 1000)

        self.env = StreamExecutionEnvironment.get_execution_environment()
        here = os.path.dirname(os.path.abspath(__file__))
        self.env.add_python_file(os.path.join(here, "rt_sink.py"))
        self.t_env = StreamTableEnvironment.create(self.env)
        settings = {
            "table.local-time-zone": "UTC",
            "pipeline.name": name,
            "execution.checkpointing.interval": f"{CHECKPOINT_INTERVAL_S} s",
            **(config or {}),
        }
        for key, value in settings.items():
            self.t_env.get_config().set(key, value)

    def source(self, view: str, topic: str) -> None:
        columns, watermark = TOPICS[topic]
        with open(os.path.join(SCHEMA_DIR, f"{topic}.avsc")) as f:
            schema_text = f.read()
        if {f["name"] for f in json.loads(schema_text)["fields"]} != {name for name, _ in columns}:
            raise RuntimeError(f"Job columns and the schema of {topic} differ")
        full = TOPIC_PREFIX + topic
        start = ("'scan.startup.mode' = 'earliest-offset'," if self.start_ms is None else
                 f"'scan.startup.mode' = 'timestamp', 'scan.startup.timestamp-millis' = '{self.start_ms}',")
        ddl = ",\n            ".join(f"`{n}` {t}" for n, t in columns)
        self.t_env.execute_sql(f"""
            CREATE TABLE {view} (
                {ddl},
                WATERMARK FOR event_ts AS {watermark}
            ) WITH (
                'connector' = 'kafka',
                'topic' = '{full}',
                'properties.bootstrap.servers' = '{BOOTSTRAP_SERVERS}',
                {source_options("flink-" + self.name)}
                'properties.group.id' = 'flink-{TOPIC_PREFIX}{self.name}',
                {start}
                'format' = 'avro-confluent',
                'avro-confluent.url' = '{SCHEMA_REGISTRY_URL}',
                'avro-confluent.subject' = '{full}-value',
                'avro-confluent.schema' = '{schema_text.replace("'", "''")}'
            )
        """)

    def downloads(self) -> None:
        """The view `downloads`: successful package downloads."""
        self.source("package_downloads", "cran_mirror_package_downloads")
        self.t_env.execute_sql(
            "CREATE TEMPORARY VIEW downloads AS SELECT * FROM package_downloads WHERE outcome = 'SUCCESS'")

    def releases(self) -> None:
        """The views `release_events` and `releases`.

        release_events: releases and tag creations on upstream repositories. cran/* is left out: it is
        CRAN's archive, and its events arrive about a day late.
        releases: versioned view, the latest release of each package at any event time (the build
        side of the temporal joins).
        """
        self.source("github", "github_repo_updates_clean")
        self.t_env.execute_sql("""
            CREATE TEMPORARY VIEW release_events AS
            SELECT event_ts, repo_name, event_type, packages,
                   COALESCE(release_tag, `ref`) AS release_tag
            FROM github
            WHERE repo_name NOT LIKE 'cran/%'
              AND (event_type = 'ReleaseEvent' OR (event_type = 'CreateEvent' AND ref_type = 'tag'))
        """)
        self.t_env.execute_sql("""
            CREATE TEMPORARY VIEW package_releases AS
            SELECT t.package_name, e.repo_name, e.release_tag, e.event_ts
            FROM release_events AS e CROSS JOIN UNNEST(e.packages) AS t (package_name)
            WHERE t.package_name IS NOT NULL AND e.release_tag IS NOT NULL
        """)
        # The deduplication below silently drops a release that arrives after a newer one of the same package, and
        # a feed lists the newest event first, so two releases of one fetch would lose the older version. An OVER
        # window on the event time holds each release until the watermark passes it and lets them through in order
        # (ORDER BY in a view is removed by the optimizer). It also drops those more than 6 h late.
        # earlier_releases is only there to keep the window in the plan.
        self.t_env.execute_sql("""
            CREATE TEMPORARY VIEW ordered_releases AS
            SELECT package_name, repo_name, release_tag, event_ts,
                   COUNT(*) OVER (PARTITION BY package_name ORDER BY event_ts
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS earlier_releases
            FROM package_releases
        """)
        self.t_env.execute_sql("""
            CREATE TEMPORARY VIEW releases AS
            SELECT package_name, repo_name, release_tag, event_ts
            FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY package_name ORDER BY event_ts DESC) AS row_num
                FROM ordered_releases
                WHERE earlier_releases > 0
            )
            WHERE row_num = 1
        """)

    def to_cassandra(self, query: str, table: str, columns: list[str]) -> None:
        """Upserts the rows of a query, whose columns are `columns` in this order, into a table."""
        stream = self.t_env.to_changelog_stream(self.t_env.sql_query(query))
        stream.map(CassandraUpsert(CASSANDRA_HOST, KEYSPACE, table, columns), output_type=Types.BOOLEAN()) \
            .name(f"cassandra {table} ({', '.join(columns[:3])}...)")

    def run(self) -> None:
        self.env.execute(self.name)
