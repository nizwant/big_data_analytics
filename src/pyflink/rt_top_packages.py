"""Speed layer: the 20 packages with the most client IPs in the last 15 and 60 minutes (rt_top_packages).

Sliding windows, updated every RT_TOP_SLIDE_MINUTES (default 1). The rows are keyed by (window, rank),
so each update overwrites the previous ranking; updated_at is the window's end.
"""

import os

from rt_common import Job

SLIDE_MINUTES = int(os.environ.get("RT_TOP_SLIDE_MINUTES", "1"))
TOP = 20


def main() -> None:
    job = Job("rt_top_packages", lookback_hours=1)
    job.downloads()
    for label, minutes in (("15m", 15), ("60m", 60)):
        job.t_env.execute_sql(f"""
            CREATE TEMPORARY VIEW counts_{label} AS
            SELECT window_start, window_end, package_name,
                   COUNT(*) AS downloads, COUNT(DISTINCT ip) AS unique_ips
            FROM TABLE(HOP(TABLE downloads, DESCRIPTOR(event_ts),
                           INTERVAL '{SLIDE_MINUTES}' MINUTE, INTERVAL '{minutes}' MINUTE))
            GROUP BY window_start, window_end, package_name
        """)
        job.to_cassandra(
            f"""
            SELECT '{label}', CAST(rank_no AS INT), package_name, downloads, unique_ips, window_end
            FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY window_start, window_end
                                             ORDER BY unique_ips DESC, downloads DESC, package_name) AS rank_no
                FROM counts_{label}
            )
            WHERE rank_no <= {TOP}
            """,
            "rt_top_packages",
            ["window", "rank", "package_name", "downloads", "unique_ips", "updated_at"],
        )
    job.run()


if __name__ == "__main__":
    main()
