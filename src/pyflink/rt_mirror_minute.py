"""Speed layer: requests, downloads, bytes, errors and client IPs of the mirror per minute (rt_mirror_minute).

The logs and the downloads are unioned and counted per minute of the event time; no join is needed. The counts are a
running aggregate, not a window: the row of a minute is written again every FLUSH_S seconds while records for it
arrive, so the current minute is in the table within seconds, incomplete until it is over. A record that arrives late
is added to its minute instead of being dropped. updated_at is the time of the newest request counted in the minute.
"""

from datetime import datetime, timezone

from rt_common import Job

FLUSH_S = 2
# How long the counts of a minute are kept after its last record. A record that comes later than that would start the
# minute again from 0 and overwrite its row, so this is longer than an ingest outage is expected to last.
STATE_TTL_H = 24


def first_full_minute(start_ms: int) -> str:
    """The first minute that starts after start_ms (epoch ms), as an SQL timestamp in UTC."""
    return datetime.fromtimestamp((start_ms // 60_000 + 1) * 60, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def main() -> None:
    job = Job("rt_mirror_minute", lookback_hours=1, config={
        "table.exec.state.ttl": f"{STATE_TTL_H} h",
        "table.exec.mini-batch.enabled": "true",
        "table.exec.mini-batch.allow-latency": f"{FLUSH_S} s",
        "table.exec.mini-batch.size": "5000",
    })
    job.source("logs", "cran_mirror_logs_clean")
    job.downloads()
    job.t_env.execute_sql("""
        CREATE TEMPORARY VIEW traffic AS
        SELECT CAST(FLOOR(event_ts TO MINUTE) AS TIMESTAMP(3)) AS minute_ts, CAST(event_ts AS TIMESTAMP(3)) AS ts, ip,
               1 AS requests, 0 AS downloads, COALESCE(bytes_sent, 0) AS bytes_sent,
               CASE WHEN status >= 400 AND status < 500 THEN 1 ELSE 0 END AS errors_4xx,
               CASE WHEN status >= 500 THEN 1 ELSE 0 END AS errors_5xx
        FROM logs
        UNION ALL
        SELECT CAST(FLOOR(event_ts TO MINUTE) AS TIMESTAMP(3)), CAST(event_ts AS TIMESTAMP(3)), CAST(NULL AS STRING),
               0, 1, 0, 0, 0
        FROM downloads
    """)
    # A start from a timestamp reads only a part of the minute it falls in (and stragglers of earlier ones), which
    # would overwrite the complete rows of the previous run, so those minutes are left alone.
    complete = ""
    if job.start_ms is not None:
        complete = f"WHERE minute_ts >= TIMESTAMP '{first_full_minute(job.start_ms)}'"
    job.to_cassandra(
        f"""
        SELECT CAST(minute_ts AS DATE), minute_ts,
               CAST(SUM(requests) AS BIGINT), CAST(SUM(downloads) AS BIGINT), SUM(bytes_sent),
               CAST(SUM(errors_4xx) AS BIGINT), CAST(SUM(errors_5xx) AS BIGINT), COUNT(DISTINCT ip), MAX(ts)
        FROM traffic
        {complete}
        GROUP BY minute_ts
        """,
        "rt_mirror_minute",
        ["day", "minute", "requests", "downloads", "bytes_sent", "errors_4xx", "errors_5xx", "unique_ips",
         "updated_at"],
    )
    job.run()


if __name__ == "__main__":
    main()
