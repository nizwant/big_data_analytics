# 2026-12-14: speed-layer PoC parked, second Flink TaskManager and duplicate-job guard (SL-2)

Conversation with Claude Code. User messages are verbatim; assistant replies are condensed. The assistant's
clarifying questions are listed with the options offered and the answer chosen. Context-compaction messages are left
out.

---

**User:** Speed layer PoC: BACKLOG.md tasks SL-1 and SL-2. Read BACKLOG.md, tasks D and E in
deliverables/Milestone_2.tex, deliverables/Milestone_3_notes.md and src/pyflink/. I want a PoC: windowed Flink jobs
and joins between the CRAN and GitHub streams, written to rt_* tables in Cassandra. Show me which joins make sense with
our data and propose a plan. If you are not sure of anything, ask me. Work on a new branch feat/speed-layer-poc off
feat/spark-compaction-of-flink. poc meaning end to end speed layer for one area, not the whole speed layer, I want to
test the approach, something that will be used as a template in the rest of the speed layer

**Assistant:** Read the sources and looked at real data. The dev NameNode was down and the Kafka data topics had
expired, so the GitHub Parquet files were read straight from the DataNode block files with pyarrow.
- **What the data allows:**
  - **`cran/*` repos:** each emits one PushEvent to master per CRAN publication, and the feed covers every CRAN
    package. The push carries no version: there are no tag events, and GitHub dropped the commit lists from push
    payloads. ReleaseEvents are rare (8 vs 222 pushes) but carry the exact CRAN version. About 37 cran pushes a day
    reached dev.
  - **Upstream repos:** about 6 ReleaseEvents a day on dev's capped watch-list, and 93% of the tags parse as
    `[v]X.Y.Z`. The new version is usually not on CRAN yet.
  - **Mirror downloads:** a sample hour has 7,420 requests and 1,866 downloads over 1,093 packages, at most 9 for any
    package, and one crawler IP makes 107 of them. The top 10 packages are 3.7%. The dev watch-list (2,633
    packages) covers 7.2% of the downloads.
- **Joins, with a verdict:**
  - (A) cran publication × downloads: **yes**;
  - (B) upstream release × downloads: **yes**, as a separate series;
  - (C) watch-list enrichment: later;
  - (D) a window join on activity: **no**;
  - (E) `logs_clean` × downloads: **no**.
- **Proposed area for the template:** "release impact". It is an interval join of publication events (GitHub side,
  `fetched_ts` as the rowtime) with `cran_mirror_package_downloads` on `package_name`, from −24 h to +48 h around the
  release, bucketed by hour since the release. It writes `rt_release_downloads` and `rt_recent_releases`. Count
  distinct IPs, because single packages have so few downloads.
- **Latency:** event-time TVF windows cannot meet 5–10 s with the decided 1-minute watermark, so the plan used
  updating buckets with mini-batch. On restart, the job replays from a Kafka timestamp.

### Questions and answers

1. **Which GitHub events should the PoC join with mirror downloads?** Options:
   - *Both, kept apart* (recommended; one join, and a `source` column keeps the cran and upstream series separate);
   - *Only cran/\* publications* (highest hit rate; measures how fast the mirror's users pick up a new version);
   - *Only upstream releases* (what Milestone 1 literally promised; sparse).

   Not answered (the PoC was parked, see 4).
2. **How should the time-bucketed results be produced?** Options:
   - *Live buckets; TVF later* (recommended; updating hourly buckets meet 5–10 s);
   - *Live buckets + a TVF surge alert* (both templates at once; alerts would be rare and noisy);
   - *TVF windows only* (simplest semantics; the latency target is not met and goes into the report as a limit).

   Not answered.
3. **How long should the speed layer follow a release, and how does a resubmitted job get its state back?** Options:
   - *48 h, replay Kafka* (recommended; the `rt_*` TTL that Milestone 1 promised);
   - *21–30 days as drafted* (Kafka cannot replay that far, so savepoints are needed, and the report needs the TTL
     deviation).

   Not answered.
4. **SL-2: what should the PoC branch do with the unmerged branch `feat/flink-second-taskmanager` (6 Dec:
   `taskmanager2` and `src/pyflink/submit.py`)?** Options:
   - *Merge that branch* (recommended);
   - *Only taskmanager2*;
   - *Leave SL-2 to Łukasz*.

   **Answer (own words):** "lets drop the poc and lets make first sl-2 if it is almost done, lets review what is on
   this branch and if it is good lets create new pr on stack"

---

**Assistant:** Reviewed the branch (two commits: `taskmanager2` as a YAML anchor copy of `taskmanager`, and
`submit.py`, which cancels any live job with the same name before `flink run`, with jobs named after their script).
Proposed a plan. Verdict: a good core, not mergeable as it was.
- **Must fix:**
  1. **Stale base:** conflicts with the stack in `docker-compose.yml` and `deploy/README.md`.
  2. **Never tested with the job containers.**
  3. **One-time migration hole:** the jobs on stage and prod were submitted without a name, so the new containers
     cannot find them, and the first deploy would leave two copies of every job.
  4. **`deploy/flink_job_id.sh` classified jobs by plan text,** which breaks once a job reads both GitHub and
     download topics (SL-1).
  5. **Wrong memory numbers:** prod TaskManagers have 5 GB, not 3.
  6. **Docs contradicted each other after the merge.**
- **Additions:** a TaskManager count in the health check, and unit tests for `submit.py`.
- **Follow-ups for the backlog:** stop with a savepoint instead of cancel; spread the slots over the two
  TaskManagers.

**User:** approved the plan (no text).

**Assistant:**
- **Merge:** merged `feat/spark-compaction-of-flink` into the branch (a merge commit holding only the conflict
  resolution), then committed the fixes separately.
- **Code:**
  - `deploy/flink_job_id.sh` matches the job name first. It falls back to the plan only for unnamed jobs and accepts a
    job name as the kind.
  - `HEALTH_EXPECT_TASKMANAGERS` (2 in compose): `/health/flink` is WARN with fewer, FAIL with none.
  - `src/pyflink/test_submit.py`: 9 unit tests with the JobManager's REST API faked.
  - Compose comments corrected.
- **Docs:**
  - `deploy/README.md`: "Flink jobs", where a job change is only `build` + `up -d --no-deps`, and "First rollout of
    the job guard and the second TaskManager", the one-time step for stage and prod.
  - README.
  - Milestone 3 notes: the corrected memory row, why a second TaskManager, why the containers own their jobs, and
    the test results.
  - BACKLOG: SL-2 removed; the PoC's data notes added under SL-1; the two follow-ups added to SMALL.
- **Dev test:**
  - The NameNode and the Schema Registry were started again (both had exited).
  - **Rollout rehearsal by hand,** starting from the old job containers (three unnamed `insert-into_…` jobs):
    - the new `flink_job_id.sh` found all three by their plan;
    - recreating one container without the rollout step gave **two copies** of its job;
    - the documented procedure left 3 named jobs, 2 TaskManagers and 7 of 14 slots free.
  - **`tests/flink_restart/run_test.sh` passed:**
    - restart and forced recreate of a job container: the old copy CANCELED before the new submit;
    - an unnamed job: two copies without the rollout step, one after it;
    - `taskmanager2` stopped: all jobs back on `taskmanager`, and `/health/flink` WARN "1/2 TaskManagers"; OK after
      the start;
    - the clean topics kept growing;
    - a monitor polling every 2 s never saw two live jobs with the same name.
  - **First run of the test:** it hung, because the PyFlink client waits for its job even with `flink run -d`. The test
    now runs that client in the background.
  - **Unit tests:** 34 pass.
  - **`docker stop` works again** on this machine, so the AppArmor workaround was not needed.
- **Pushed. Opened PR #18**, "Second Flink TaskManager and a guard against duplicate jobs", 6/6 of the stack, base
  #17. Its description has the one-time rollout for stage and prod. Stage and prod were not touched.

---

**User:** can you make commit and pr as mine?

**Assistant:**
- **Commits:** 4 of the 5 commits in the PR had a `Co-Authored-By: Claude` trailer (the original `a62f676` too). Only
  their messages were rewritten, with the same trees, authors and dates, then pushed with `--force-with-lease`.
- **PR description:** the "Generated with Claude Code" line was removed through the GitHub API (`gh pr edit` fails on
  this repo with a Projects (classic) error).

---

**User:** this does not have conversation could you add one

**Assistant:** Wrote this file.

Open:
- The first rollout on stage and prod (`deploy/README.md`, "First rollout of the job guard"). It must come before
  any Flink job container there is recreated.
- SL-1, the speed-layer PoC: questions 1–3 above still need answers. The data notes are in BACKLOG.md under SL-1.
- The test logs in `deliverables/test_logs/flink_restart/` are ignored by git (`*.log`).
- On dev, the NameNode, the Schema Registry, the log generator and the three Flink jobs are still running.
