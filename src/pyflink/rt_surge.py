"""Speed layer: packages whose hourly downloads jump (rt_surge_alerts), with the release behind the jump.

An alert is an hour with at least SURGE_MIN_IPS client IPs (default 20) that is at least SURGE_FACTOR
(default 3) times the hourly average of the 24 h before it (at least 1). It is written when the hour
closes. About 6 h later the temporal join with the releases adds, to the same row, the latest upstream
release of the package as of the alert: release_tag (empty if there was none in the 7 days before),
hours_since_release and release_checked_at. An empty release_checked_at means "not checked yet".

The first 24 h after the start of the input have no full baseline; after a restart from a timestamp
(see rt_common) alerts from that window are not written.
"""

import os
from datetime import datetime, timezone

from rt_common import Job

MIN_IPS = int(os.environ.get("SURGE_MIN_IPS", "20"))
FACTOR = float(os.environ.get("SURGE_FACTOR", "3"))


def main() -> None:
    # State (releases, 24 h of hourly counts) is dropped 9 days of wall time after its last use.
    job = Job("rt_surge", lookback_hours=7 * 24 + 6, config={"table.exec.state.ttl": "9 d"})
    job.downloads()
    job.releases()
    warm = ""
    if job.start_ms is not None:
        since = datetime.fromtimestamp(job.start_ms / 1000 + 24 * 3600, timezone.utc)
        warm = f"AND detected_at >= TIMESTAMP '{since:%Y-%m-%d %H:%M:%S}'"
    job.t_env.execute_sql("""
        CREATE TEMPORARY VIEW hourly AS
        SELECT package_name, window_time AS detected_at, COUNT(DISTINCT ip) AS window_count
        FROM TABLE(TUMBLE(TABLE downloads, DESCRIPTOR(event_ts), INTERVAL '1' HOUR))
        GROUP BY window_start, window_end, window_time, package_name
    """)
    job.t_env.execute_sql("""
        CREATE TEMPORARY VIEW with_total AS
        SELECT package_name, detected_at, window_count,
               SUM(window_count) OVER (PARTITION BY package_name ORDER BY detected_at
                   RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW) AS total
        FROM hourly
    """)
    # Hours without a download have no row, so the average divides the sum by 24, not by the rows.
    job.t_env.execute_sql(f"""
        CREATE TEMPORARY VIEW alerts AS
        SELECT package_name, detected_at, window_count,
               (total - window_count) / CAST(24 AS DOUBLE) AS baseline
        FROM with_total
        WHERE window_count >= {MIN_IPS}
          AND window_count >= {FACTOR} * GREATEST((total - window_count) / CAST(24 AS DOUBLE), 1) {warm}
    """)
    job.to_cassandra(
        """
        SELECT CAST(detected_at AS DATE), CAST(detected_at AS TIMESTAMP(3)), package_name, window_count,
               baseline, window_count / GREATEST(baseline, 1)
        FROM alerts
        """,
        "rt_surge_alerts",
        ["day", "detected_at", "package_name", "window_count", "baseline", "factor"],
    )
    job.to_cassandra(
        """
        SELECT CAST(a.detected_at AS DATE), CAST(a.detected_at AS TIMESTAMP(3)), a.package_name,
               CASE WHEN r.event_ts >= a.detected_at - INTERVAL '7' DAY THEN r.release_tag END,
               CASE WHEN r.event_ts >= a.detected_at - INTERVAL '7' DAY
                    THEN TIMESTAMPDIFF(HOUR, r.event_ts, CAST(a.detected_at AS TIMESTAMP(3))) END,
               CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))
        FROM alerts AS a
        LEFT JOIN releases FOR SYSTEM_TIME AS OF a.detected_at AS r ON a.package_name = r.package_name
        """,
        "rt_surge_alerts",
        ["day", "detected_at", "package_name", "release_tag", "hours_since_release", "release_checked_at"],
    )
    job.run()


if __name__ == "__main__":
    main()
