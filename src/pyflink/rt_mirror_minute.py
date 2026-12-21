"""Speed layer: requests, downloads, bytes, errors and client IPs of the mirror per minute (rt_mirror_minute).

The logs and the downloads are unioned into one minute window; no join is needed. A minute is written
when the watermark passes it (about 1 minute after it ends).
"""

from rt_common import Job


def main() -> None:
    # The log topic is not keyed, so a partition can be idle for a while and must not hold the watermark back.
    job = Job("rt_mirror_minute", lookback_hours=1, config={"table.exec.source.idle-timeout": "60 s"})
    job.source("logs", "cran_mirror_logs_clean")
    job.downloads()
    job.t_env.execute_sql("""
        CREATE TEMPORARY VIEW traffic AS
        SELECT event_ts, ip, 1 AS requests, 0 AS downloads, COALESCE(bytes_sent, 0) AS bytes_sent,
               CASE WHEN status >= 400 AND status < 500 THEN 1 ELSE 0 END AS errors_4xx,
               CASE WHEN status >= 500 THEN 1 ELSE 0 END AS errors_5xx
        FROM logs
        UNION ALL
        SELECT event_ts, CAST(NULL AS STRING), 0, 1, 0, 0, 0 FROM downloads
    """)
    job.to_cassandra(
        """
        SELECT CAST(window_start AS DATE), window_start,
               CAST(SUM(requests) AS BIGINT), CAST(SUM(downloads) AS BIGINT), SUM(bytes_sent),
               CAST(SUM(errors_4xx) AS BIGINT), CAST(SUM(errors_5xx) AS BIGINT), COUNT(DISTINCT ip)
        FROM TABLE(TUMBLE(TABLE traffic, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE))
        GROUP BY window_start, window_end
        """,
        "rt_mirror_minute",
        ["day", "minute", "requests", "downloads", "bytes_sent", "errors_4xx", "errors_5xx", "unique_ips"],
    )
    job.run()


if __name__ == "__main__":
    main()
