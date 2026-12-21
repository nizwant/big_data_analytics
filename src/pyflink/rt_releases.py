"""Speed layer: recent releases (rt_github_releases) and how each one is being downloaded (rt_release_pulse).

rt_github_releases: releases and tag creations on upstream repositories, written as they arrive.

rt_release_pulse: the temporal join of the download stream with the releases. Each download is matched
with the latest release of its package as of the download's own time, and counted for that release if
it happened within 7 days after it. new_version_downloads are those of the tagged version (the number
at the end of the tag; "." and "-" are the same separator, as in batch_release_lag). The join waits
for the GitHub watermark, so the numbers are about 6 h behind; updated_at is the time of the latest
download counted.
"""

from rt_common import Job

HORIZON_DAYS = 7


def main() -> None:
    job = Job("rt_releases", lookback_hours=HORIZON_DAYS * 24 + 6, config={
        "table.exec.state.ttl": "9 d",
        "table.exec.mini-batch.enabled": "true",
        "table.exec.mini-batch.allow-latency": "5 s",
        "table.exec.mini-batch.size": "5000",
    })
    job.downloads()
    job.releases()
    job.to_cassandra(
        """
        SELECT CAST(event_ts AS DATE), CAST(event_ts AS TIMESTAMP(3)), repo_name, event_type, release_tag, packages
        FROM release_events
        """,
        "rt_github_releases",
        ["day", "event_ts", "repo_name", "event_type", "release_tag", "packages"],
    )
    # After a restart from a timestamp, a release older than the start would be counted from a part of
    # its downloads only and overwrite the complete row, so it is left alone.
    complete = ""
    if job.start_ms is not None:
        complete = f"AND UNIX_TIMESTAMP(CAST(r.event_ts AS STRING)) >= {job.start_ms // 1000}"
    job.t_env.execute_sql(f"""
        CREATE TEMPORARY VIEW attributed AS
        SELECT d.package_name, d.ip, d.event_ts AS download_ts,
               CAST(r.event_ts AS TIMESTAMP(3)) AS release_ts, r.repo_name, r.release_tag,
               CASE WHEN REPLACE(d.package_version, '-', '.') =
                         REPLACE(REGEXP_EXTRACT(r.release_tag, '([0-9]+([.-][0-9]+)*)$', 1), '-', '.')
                    THEN 1 ELSE 0 END AS is_new_version
        FROM downloads AS d
        JOIN releases FOR SYSTEM_TIME AS OF d.event_ts AS r ON d.package_name = r.package_name
        WHERE d.event_ts < r.event_ts + INTERVAL '{HORIZON_DAYS}' DAY {complete}
    """)
    job.to_cassandra(
        """
        SELECT CAST(release_ts AS DATE), release_ts, package_name, repo_name, release_tag,
               COUNT(*), COUNT(DISTINCT ip), CAST(SUM(is_new_version) AS BIGINT),
               MAX(CAST(download_ts AS TIMESTAMP(3)))
        FROM attributed
        GROUP BY release_ts, package_name, repo_name, release_tag
        """,
        "rt_release_pulse",
        ["day", "release_ts", "package_name", "repo_name", "release_tag", "downloads_since", "unique_ips_since",
         "new_version_downloads", "updated_at"],
    )
    job.run()


if __name__ == "__main__":
    main()
