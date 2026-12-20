# 2026-12-06 and 2026-12-14: second Flink TaskManager and duplicate-job guard (SL-2)

Two conversations with Claude Code on branch `feat/flink-second-taskmanager`: the first one (6 Dec) built its first two
commits, and the second one (14 Dec) reviewed, tested and opened it as PR #18. User messages are verbatim; assistant
replies are condensed. The assistant's clarifying questions are listed with the options offered and the answer
chosen. Context-compaction messages and the parts of both sessions that belong to other work are left out (on 6 Dec,
a project-status question asked on `feat/geo-ip-lookup-module`).

## Part 1, 2026-12-06: Flink slots, `taskmanager2` (`a62f676`) and the guard (`6a49e3c`)

---

**User:** what are flink slots, where they are configured, how each slot uses compute?

**Assistant:**
- **What a slot is:** room in a TaskManager (the worker JVM) for one parallel instance of a job. Flink packs one
  instance of every operator of a job into one slot, so a job needs as many slots as its parallelism. The two CRAN
  jobs run at parallelism 3 and the GitHub job at 1: 3 + 3 + 1 = 7, every slot there was, so a fourth job could not be
  scheduled.
- **Where it is set:**
  - `docker-compose.yml`, block `x-flink` (`FLINK_PROPERTIES`): `taskmanager.numberOfTaskSlots: 7`,
    `parallelism.default: 3`, `taskmanager.memory.process.size`;
  - the GitHub job's container submits with `-p 1`;
  - stage and prod override none of this.
- **Compute:**
  - **CPU** is shared, not split: the slots are threads in one JVM, and the container has no CPU limit.
  - **Memory:** only managed memory (~1 GB, ~143 MB per slot) is reserved per slot. It serves RocksDB, Python UDF
    workers and batch operators, none of which these pure-SQL jobs use.
- **Options for room:**
  - a second TaskManager (recommended: it fits the simulated distributed system);
  - more slots plus more memory on the one TaskManager;
  - a lower managed-memory fraction.
  Caveat: a job with a Python UDF (e.g. a Cassandra writer) needs that managed memory.

**User:** summerize it for me

**Assistant:** A slot is room for one parallel copy of a job. The jobs use 3 + 3 + 1 = 7 slots, all of them. CPU is
shared by all slots and only managed memory is divided, probably unused here. The limit is a configuration number, not
hardware. Recommended adding a second TaskManager.

---

**User:** add a second taskmanager to docker-compose, but do it in a different branch

**Assistant:**
- **Branch and commit:** created `feat/flink-second-taskmanager` in a separate worktree, so the uncommitted GeoIP work
  stayed untouched. It is based on `b714a60` (`first_deploy`), the base of the GeoIP branch. Committed `a62f676`.
- **The change:**
  - `taskmanager2`, a copy of `taskmanager` (7 slots), in every environment, not only behind the `ha` profile, so dev
    gets 14 slots too;
  - README and Milestone 3 notes updated;
  - no existing service changed.
- **Dev:** only the new container was started. Flink showed 2 TaskManagers and 14 slots; the running jobs were not
  touched.
- **Merge check:** a test merge with `feat/geo-ip-lookup-module` had no conflicts.
- **Risk found: duplicate jobs.** A restarted or recreated job container submits a second copy of its job while the
  old copy keeps running. Until then there was no free slot, so the copy could not start. With 7 free slots it runs and
  writes everything twice. Any `docker compose up -d` that recreates the job containers would trigger it.

**Assistant asked:** should the job containers cancel any running job with the same name before they submit, on
this branch?

**User:** switch to this branch and lets start working there

**Assistant:**
- **The guard:**
  - `src/pyflink/submit.py` now starts each job. It cancels the live copy with the same name, waits until it has
    ended, then runs `flink run`.
  - Each job names itself after its script (`pipeline.name`).
  - The job containers run through `submit.py`, and the image includes it.
- **Docs:**
  - `deploy/README.md` no longer says to cancel by hand.
  - The Milestone 3 notes explain why the guard cancels and resubmits rather than restoring saved state: an SQL job's
    state cannot be restored reliably after its query changes. The cost is that the GitHub job forgets its
    deduplication state, as it already does when the JobManager restarts.
- **Tests:**
  - Against a fake Flink REST server: only the job's own live copy was cancelled; the submit came after the cancel had
    finished, with the arguments unchanged; a missing argument stops with an error.
  - On dev: stopping the two CRAN job containers left their jobs running in Flink, which confirms the bug.
  - `docker stop` worked again.
- **Not done:** cancelling the two running jobs was blocked by a permission check.

**Assistant asked:** may it cancel the two running CRAN jobs on dev (`insert-into_…`) and restart their containers to
test the guard? Not answered: the next message was a question.

---

**User:** why couldnt we just increse the slot number?

**Assistant:**
- **It works too,** with almost the same capacity. The duplicate-job problem would be the same either way: it comes
  from free slots, not from the second TaskManager, so the guard is needed either way.
- **One TaskManager with 14 slots:** a one-line change that saves ~0.5 GB of per-process overhead. If it dies, every
  job stops until Docker restarts it.
- **Two TaskManagers:** if one dies, its jobs restart on the other, but only while that one has free slots. It fits
  the simulated distributed system, like the Spark workers and DataNodes.

**Assistant asked:** switch to one TaskManager with 14 slots, or keep the second one? Not answered: the next message was
a question.

**User:** what is the industry standard with slots number?

**Assistant:**
- **The standard:** slots are sized to CPU cores, not to the jobs. The Flink docs say "typically proportional to the
  number of physical CPU cores". In containers that means small TaskManagers with 1–4 slots each and a CPU limit equal
  to the slot count.
- **This project:** the 7 slots came from the jobs (3 + 3 + 1), and no Flink container has a CPU limit. Parallelism 3
  for about 2–4 requests a second is far more than needed; it was chosen to match the 3 Kafka partitions.
- **Suggested:**
  - run the CRAN jobs with parallelism 1: 3 slots instead of 7, and about 60 instead of 180 small files an hour per
    sink;
  - set the slot count and a CPU limit to the cores Flink gets on the VM;
  - the second TaskManager would then be optional.
  The guard is still needed.

**Assistant asked:** make those changes? Not answered: the next message was a question.

**User:** isnt there any build in solution for guard, it seams like a common problem?

**Assistant:**
- **Yes: Application Mode,** the standard way to run long-lived streaming jobs. Each job gets its own cluster and runs
  inside its JobManager, so restarting the container ends the old job with it and duplicates cannot happen. The image
  supports it for Python jobs (`standalone-job -py …`, checked in the jars). On Kubernetes, the Flink Kubernetes
  Operator does this.
- **A partial alternative:** a session-cluster option that rejects a duplicate job id. It would also reject a redeploy
  of changed code while the old copy runs.
- **Costs here:**
  - six containers for three jobs instead of a shared JobManager and TaskManagers;
  - about 1–2 GB more RAM;
  - three Flink web UIs, so the health check, `deploy/inspect.sh`, the ports and the README would change;
  - cancelling a job in the UI makes its container start it again.
- **Gains:** the slot question goes away; `submit.py`, the job names and `taskmanager2` would be removed.

**Assistant asked:** switch the branch to Application Mode and drop the guard and the second TaskManager? Not answered;
the session ended here.

**After the session:** the guard was committed as it stood (`6a49e3c`, "feat: guard"), with the shared session
cluster and both TaskManagers. Parallelism 1 and Application Mode were not taken up, and the branch was not pushed.

## Part 2, 2026-12-14: review, dev test and PR #18

---

**User:** Speed layer PoC: BACKLOG.md tasks SL-1 and SL-2. Read BACKLOG.md, tasks D and E in
deliverables/Milestone_2.tex, deliverables/Milestone_3_notes.md and src/pyflink/. I want a PoC: windowed Flink jobs
and joins between the CRAN and GitHub streams, written to rt_* tables in Cassandra. Show me which joins make sense with
our data and propose a plan. If you are not sure of anything, ask me. Work on a new branch feat/speed-layer-poc off
feat/spark-compaction-of-flink. poc meaning end to end speed layer for one area, not the whole speed layer, I want to
test the approach, something that will be used as a template in the rest of the speed layer

**Assistant:** Looked at the real data for the SL-1 joins. The findings are in BACKLOG.md under SL-1, "Data notes from
a parked PoC". Then asked four questions. Questions 1–3 were about the PoC itself (which release events to join, live
buckets or TVF windows, a 48 h horizon or 21–30 days) and were not answered, because the PoC was parked. The question
that decided this work:

### Question and answer

**SL-2: what should the PoC branch do with the unmerged branch `feat/flink-second-taskmanager` (6 Dec: `taskmanager2`
and `src/pyflink/submit.py`)?** Options:
- *Merge that branch* (recommended);
- *Only taskmanager2*;
- *Leave SL-2 to Łukasz*.

**Answer (own words):** "lets drop the poc and lets make first sl-2 if it is almost done, lets review what is on this
branch and if it is good lets create new pr on stack"

---

**Assistant:** Reviewed the branch and proposed a plan. Verdict: a good core, not mergeable as it was.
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
- **Pushed. Opened PR #18**, "Second Flink TaskManager and a guard against duplicate jobs", 6/6 of the stack, base
  #17. Its description has the one-time rollout for stage and prod. Stage and prod were not touched.

---

**User:** this does not have conversation could you add one

**Assistant:** Wrote this log of the 14 Dec session, committed it and pushed it to PR #18.

**User:** could you somehow merge the conversation that built the initial 2 commits? and remove the one that are
unrelated to this effort

**User:** dont push it, let me review it

**Assistant:** Added Part 1 from the 6 Dec session and left out its unrelated project-status question. Shortened the
speed-layer PoC part of 14 Dec to the question that started this work. Left the change uncommitted for review.

---

**User:** who setup the original 7 number of slots and why they chosed this number, what was reasoning?

**Assistant:** From git and the team's conversation logs:
- **ZetrextJG set 6 slots** (`e6fc2f1`, 22 Nov) when the second CRAN job was added, "so both jobs fit". Each CRAN job
  runs at parallelism 3 because every topic has 3 partitions. A drop to 3 slots the same day, to save RAM, left the
  downloads job without slots (RUNNING, tasks never started), so it went back to 6.
- **Aleks Kapich raised it to 7** (`0a5acfe`, 22 Nov) for the GitHub job, which is submitted with `-p 1`. The only
  recorded reason is the compose comment "The two CRAN jobs take 3 slots each, the GitHub job 1". Why that job uses
  parallelism 1 is not written down.
- So 7 is the sum of the jobs' parallelism, never sized to CPU cores (the Flink containers have no CPU limit).

**User:** why couldnt we increase the slots numnber as well?

**Assistant:** Nothing prevents it, but a slot is only a count; what the extra jobs need is memory.
- **CPU:** more slots add none.
- **Heap:** the slots of a TaskManager share one heap (~2.2 GB on prod), which the 30-day backfill already
  stretched. `FLINK_TM_PROCESS_SIZE` would have to grow with the slots.
- **Managed memory:** split per slot: ~62 MB on prod at 7 slots, ~31 MB at 14. Python UDF workers, which SL-1 may
  need, use it.
- **For it:** failover headroom. Once SL-1 jobs take more than 7 slots, a dead TaskManager leaves jobs waiting.
- **Recommendation:** keep 7 for now; when SL-1 needs room, first run the CRAN jobs at parallelism 1 (frees 4 slots,
  a third of the small files), then raise slots and memory together.

**User:** won't it be hard on dev to run two taskmanagers?

**Assistant:** Measured on this machine (30 GB, 12 cores): `taskmanager` with all 7 job slots 1.49 GiB, `taskmanager2`
idle 0.59 GiB and 0.2% CPU. Flink does not spread the slots, so the second one stays idle. Worst case each may
grow to 3 GB on dev. A teammate's 15 GB machine was already swapping on 22 Nov. Offered to put `taskmanager2` behind
a profile, like `datanode2/3` behind `ha`.

**User:** yes please lets do it

**Assistant:**
- **`taskmanager2` is now in the `ha` profile,** like the extra Kafka nodes, DataNodes and Spark workers.
  - Dev runs one TaskManager unless `COMPOSE_PROFILES=ha` is set.
  - Stage and prod get `ha` from their env files, so nothing changes there. Checked with `docker compose config`:
    both still have `taskmanager2`, and prod keeps 5 GB each.
- **Health:** `HEALTH_EXPECT_TASKMANAGERS` defaults to 1 in compose and is 2 in `stage.env` and `prod.env`, like the
  DataNode count.
- **Checked on dev:** with the default, health showed "2/1 TaskManagers" OK; with `taskmanager2` stopped, "1/1",
  OK, and the three jobs RUNNING on one TaskManager.
- **The integration test** now starts `taskmanager2` and sets the health check to 2 when they are missing.
- **Docs:** README, `deploy/README.md`, BACKLOG (SL-1: dev has no free slot without `ha`) and the Milestone 3 notes
  updated.
- **Not pushed;** left for review together with this log.
  - The integration test passed again, starting from one TaskManager.

**User:** can we decrease the two flink that uses 3 slots to 2 slots, what are the consequenses?

**Assistant:** Possible: these jobs keep no state, and a resubmitted job reads all partitions from the committed
offsets.
- **Parallelism 2:**
  - one subtask reads two of the 3 partitions (a 2:1 split);
  - throughput is no concern (2-4 requests a second);
  - 5 slots instead of 7;
  - about a third fewer files from those sinks.
- **How:** set it with `-p` on the two job commands, not with `parallelism.default`, which would restart the whole
  Flink cluster.
- **Recommendation:** go to 1 rather than 2. 1 and 3 are the only even splits of 3 partitions, and the GitHub job
  already runs at 1.

**User:** lets change it to 1 but only on dev, and do it in this PR

**Assistant:**
- **The change:** `FLINK_CRAN_PARALLELISM` (default 1) is passed with `-p` to the two CRAN job containers.
  `stage.env` and `prod.env` set it to 3, so stage and prod are unchanged; checked with `docker compose config`.
- **Applied on dev:** recreating the two containers made the guard cancel the parallelism-3 copies and submit at 1.
  The ingest jobs now take 3 slots, so one TaskManager has 4 free. The committed offsets advance on all 3 partitions,
  and the lag is near 0.
- **Side effect found:** `cran_mirror_logs_clean` has no key. With one producer, Kafka's sticky partitioner filled
  one partition at a time: one partition got nothing for over 4 minutes. The downloads job does not mind, but an
  event-time job on that topic would need `table.exec.source.idle-timeout`. This is written in the Milestone 3 notes
  and under SL-1.
- **Docs:** compose comments, README (text and the variable table), `deploy/README.md`, BACKLOG and the Milestone 3
  notes (why 1 on dev and 3 on stage/prod, and what dev then no longer exercises).

Open:
- The first rollout on stage and prod (`deploy/README.md`, "First rollout of the job guard"). It must come before
  any Flink job container there is recreated.
- Application Mode (Part 1) is not in BACKLOG.md; parallelism 1 for the CRAN jobs is mentioned under SL-1.
- SL-1, the speed-layer PoC: questions 1–3 still need answers. The data notes are in BACKLOG.md under SL-1.
- The test logs in `deliverables/test_logs/flink_restart/` are ignored by git (`*.log`).
- On dev, the NameNode, the Schema Registry, the log generator and the three Flink jobs are still running.
