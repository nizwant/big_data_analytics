# 2026-12-20/21 — Design of the speed layer, the temporal join and the dashboard on stage

Conversation with Claude Code. This is a summary of the design decisions only: user messages that decided something are verbatim, assistant replies are condensed to the decision and its reason. Implementation steps, debugging, status questions and side sessions are left out. Secrets, tokens and passwords are not included.

## TL;DR

- **Temporal join:** mirror downloads (probe) × the latest upstream GitHub release of each package (versioned table), on event time.
- **Lateness:** 6 h watermark on the GitHub source, held in Flink state. No delayed Kafka topic, no join on `fetched_ts`. About 2.9% of releases arrive later than that and are missed by the join.
- **`cran/*` repositories** are left out of every `rt_*` table: they are CRAN's archive and arrive far too late.
- **Two speeds:** live counts, top packages, recent releases and a provisional surge alert are immediate; the release behind a surge and the release pulse follow about 6 h later.
- **Release pulse horizon:** 7 days.
- **Not built:** `rt_forecast_vs_actual`, and commits or merged PRs as a predictor of releases (signal too weak).
- **Lambda:** batch views are recomputed daily from the Parquet and are exact; the speed layer covers today and may count repeats after a restart.
- **Serving:** the dashboard reads only Cassandra. Stage gets every table except the ML ones.
- **Rollout:** test the branch on stage first, then PR, merge to `dev`, then prod.

---

**User:** Read "deliverables/dashboard_data_handoff.md" I have another agent on the batch_ views, but I need to brainstorm with you the solution to rt_ views and the joins, so that they make sense. As it is required by the project to have a temporal join in flink between our two data streams

**User:** Also remember that cran packages do not move quickly, as the system is based on volunterrs so we need to consider some kafka delays and similar soltuinos to make the solution realisitcally useful (or at least feasible). We have kafka retention of 30 days on prod so we can backfill things if needed. Also we cannot use fetched_ts (if I understand the column correctly) as the temporal join have to happen at event time not aquisition time, thus we can consider delying kafka by 5h (or similar) to match github and the mirror. Can we find a seansible solution with this workaround?

**Assistant:** Keep the join on event time and do not delay Kafka. The GitHub source gets a watermark of `fetched_ts` minus some hours, so Flink itself holds the downloads until the releases that precede them have arrived. `fetched_ts` only drives the watermark; the join compares `event_ts` with `event_ts`.

---

**User:** You can fetch clean github parquest from cran-stage VM and compute the required values (pick files which already were compacted). I agree with the 6h watermark for those two rt_tables bcs we cannot do anything different. And also the changes to the dashboard. The adjustments and backfill place on hold once the main batch_ tables are done. So dont create new jobs, just analyze the data

**Assistant:** Measured the delay between a GitHub event and its fetch on stage data. 6 h covers the upstream releases well; only the tables that need the release (surge release columns, release pulse) wait for it.

---

**User:** The Mirror actually syncs only 1 time in a day (being max 2 days delayed is the condition for cran mirrors, so it is slower moving). Also yes exlclude cran/* from rt_ bcs it will be massivelly delayed and focus on other repos (cran one is an archive of sorts so it moves with volanterrs) meassure the stats without those repos

**Assistant:** Without `cran/*`, 2.9% of releases that map to a package arrive more than 6 h late (0.7% more than 24 h); `cran/*` events have a median delay of 21 h. A new version reaches the mirror days after its GitHub release (median 46 h, 90th percentile 90 h), so a 6 h wait costs little.

---

**User:** Question, do we watch also for commit events and this can be an indication for new release incoming? Lets go with 6h on the releases (and note the 3% of late events in the docs so that when we build the deliverable we know about it). For the pulse horizon, lets stay at 7 days. Can we also connect this to a conversation I had with the batch_ agent: [status of the batch agent's work]

**User:** What about the number of commits since last release

**Assistant:** Pushes do not predict a release. Merged PRs since the last release predict it only weakly (correlation 0.10), so neither becomes an alert or a speed-layer input. A count of merged PRs since the last release could later be a descriptive batch figure on the package drill-down.

---

**User:** Okey I agree with the paragraph "What I'd do with it". Can you pickup the batch agent work, apply the rt_ changes to dev, check if those work. Then write a tldr of a plan to put that on stage? Maybe before that we can think of a way to copy the data from stage to dev to simulate this here?

**User:** For the gathering of data from stage to dev, lets make that a script which can later be used by other to seed their dev setup

**User:** Also we do not need all the data, but like 14 days of it (precise number of days, you can decide)

**Assistant:** Design choices made while building:

- Four Flink jobs: minute counts, top packages (15 and 60 minute windows, ranked by distinct IPs), surge alerts, and releases with the pulse.
- A Python Cassandra sink; every write is an upsert, so a job can rebuild from Kafka after a restart.
- The versioned release table needs a running count before the "latest release" step. Without it, two releases fetched together lose the older one.
- A surge is at least 20 client IPs in an hour and 3 times the 24 h average (my choice).
- Dev is seeded with 14 days of stage data into a separate HDFS root, then replayed in arrival order into `replay_*` topics and a separate keyspace.

---

**User:** On the main and stage the 2AM UTC staged runs finished. I want to have the dashboard on stage soon with tables beside the ML parts

**User:** Lets commit the code, push it to this branch, use this branch to test on stage, if everything works on stage then we make a PR stack it, merge to dev and push to prod main

**Assistant:** Order on stage: batch tables and dashboard first, then the speed layer, recreating one TaskManager at a time so ingestion keeps running. The release-lag window is 7 days with at least 5 downloads there (my proposal), because stage's data is too young for the default 14 days.

Found on stage: after a restart the ingest jobs write some records to Kafka twice (the sink is at least once), so the live tables briefly count more than HDFS. The batch views are not affected.

---

**User:** We can increase the heap on stage for cassandra

**Assistant:** 4 GB instead of 512 MB. The dashboard also stops rescanning whole views: the data's age comes from a few rows, and large batch reads are cached for 10 minutes. Prod needs the same heap before it gets the dashboard.

---

## Left open

- The Overview page compares today's partial day with full days (to fix).
- Whether to remove repeated records in the speed layer or only document them.
- Latency of the speed layer is not measured.
- A table of daily totals, so that the Overview page does not read all package-days.
- Prod: settings and rollout (`deliverables/issues/dashboard_numbers_on_stage.md`).
