# 2026-12-21: Milestone 3 report, presentation and tests

One conversation with Claude Code on branch `docs/milestone-3`, which wrote the three Milestone 3 deliverables
(`deliverables/Milestone_3.tex`, `Milestone_3_Presentation.tex`, `Milestone_3_Tests.tex`), their figures and the unit
test logs. User messages are verbatim, except the pasted course requirements, which are summarised. Assistant replies
are condensed. The assistant's clarifying questions are listed with the options offered and the answer chosen.
Context-compaction messages are left out.

## Part 1: planning and first drafts

---

**User:** [pasted the Milestone 3 requirements: a report (updates to the PM2 report, EDA with visualisations, system
architecture, final preprocessing, analytical module with a performance evaluation, project planning, team
contributions), a presentation, and test documentation (functional tests of the analytical module and of updated
features, evaluation of the ML models in different scenarios, test cases with objective, steps, expected and actual
result)] this is description for the milestone 3 that is due in 5 hours, look at previous milestone, keep similar
format, be succinct, in the presentation I want to show new stuff, and the visual side, are we missing anything to
this milesotone that is possible to do still in those lets say 1 hour? any diagram that needs to be updated

**Assistant:**
- **Read:** the Milestone 2 report, slides and tests, the Milestone 1 allocation table,
  `deliverables/Milestone_3_notes.md`, `BACKLOG.md`, the Streamlit README, the Cassandra schema, the speed-layer jobs
  and the Spark batch jobs.
- **Gaps against the requirements:** no EDA plots, no ML model evaluated on real data, no saved evidence for the unit
  tests, and a Milestone 2 architecture diagram that was still mostly dashed "planned" boxes.
- **Access:** stage was unreachable from this machine (`cran-stage` does not resolve), and the dev Cassandra had none
  of the `batch_*` tables.

**Assistant asked:** EDA plots and any ML evaluation need real data. How should we get it?
- Dashboard screenshots (recommended): capture the 5 stage dashboard pages; they become the EDA figures and the
  slide visuals, next to the numbers already measured on stage.
- Get SSH/VPN working, then pull Parquet or Cassandra rows and make matplotlib plots.
- A teammate with stage SSH runs a script and sends back the plots and numbers.

**User chose:** Dashboard screenshots.

**Assistant asked:** no model has been evaluated on real data yet. What should we attempt in about an hour?
- Load forecast evaluation (recommended): gradient boosting against a seasonal-naive baseline on about 15 days of
  hourly downloads, with a time split.
- The heavy-client PoC on stage with shortened windows and its controls.
- Both.
- None, report it as a limit: describe the PoC and its controls, state that 28 days of real history arrive around
  2027-01-03.

**User chose:** None, report as limit.

**Assistant asked:** who writes the three PDFs?
- Draft all three (recommended), in the Milestone 2 LaTeX format.
- Presentation only.
- Report and presentation.

**User chose:** Draft all three. The plan was then approved.

**Assistant:**
- **Unit tests:** ran every suite and saved the output to `deliverables/test_logs/unit/`. Results: poller 122, Spark
  jobs 103, health 25, dashboard 22, Flink guard 9; 281 of 281 pass. The Spark tests run inside the Spark image with
  an empty `SPARK_CONF_DIR`, because its defaults log events to `hdfs://namenode`.
- **Diagrams (TikZ):** the Lambda architecture redrawn as built (3 Kafka brokers, 2 TaskManagers, 4 speed jobs,
  Airflow DAGs, Spark, MLflow, Cassandra, Streamlit, the login at `bigcran.mi2.ai`; only model inference left dashed);
  the topics slide with the running consumers; a new `spark_batch` chain; a new temporal-join timeline (6 h wait for
  late releases, 2.9% too late).
- **Report:** updates to PM2 with reasons, EDA, architecture, preprocessing, analytical module with a metrics table,
  the heavy-client PoC as a limit, planning from `BACKLOG.md`, team contributions.
- **Tests:** test cases for the analytical module (AM-01..09), updated features (UP-01..11), ML scenarios (ML-00..06,
  pending real data), in the objective / steps / expected / actual format.

---

**User:** can you generate and show me thsoe files?

**Assistant:** Built the three PDFs with `latexmk` into `deliverables/build/`, copied them to
`TeamName_{Report,Presentation,Tests}.pdf` and opened them. Fixed on the way: an `amsmath` clash (`\cases` renamed),
a beamer TikZ style with `#1` inside a frame, and overlapping labels in two diagrams.

**User:** the photos are not showing

**Assistant:** The screenshots did not exist yet; the figures were grey placeholders. The Chrome extension was not
connected, so the plan was to capture the browser window over X11 while the user clicked through the dashboard.

**User:** okay, im logged in in brave, I have window open

**Assistant:** Recorded the Brave window every 2 s, keeping only changed frames, while the user went through the five
pages.

**User:** im done

**Assistant:**
- **Figures:** cropped 8 images from the frames into `deliverables/figures/m3_dash_*.png` (overview, real-time,
  lambda chart, release pulse, geography, mirror health, data quality, version adoption).
- **EDA rewritten with stage numbers (6 to 21 Dec):** 3.8 M requests, 1.5 TB served, 1.0 M downloads, 213 countries
  with 1.6% of downloads from Poland, 26% from cloud networks, Microsoft 14% from 156 IPs; the top 100 packages are
  only 1.4% of downloads; 4.79% client errors, no server errors; GitHub fetch delay median 1.0 h, p90 4.2 h, p99 15 h;
  release to download peak median 126 h. The overview caption notes an unexplained step in volume on 13 Dec.

## Part 2: revisions

---

**User:** team contributions do based on commit histroy

**Assistant:** Rewrote the table from `git log --all --no-merges`, with rebased duplicates counted once: Jakub 31
commits, Mateusz 33, Aleks 10, Łukasz 2, each with the areas from the commit subjects and diff statistics.

**User:** regeneate report

**Assistant:** Clean rebuild: 17 pages, no errors or unresolved references.

**User:** okay, lets do the contributions and use of ai the same as in milestone 3

**Assistant:** Read "milestone 3" as Milestone 2 and the earlier milestones. Replaced the commit table with the
Milestone 1 R/S allocation table and the Milestone 2 GenAI paragraph. The first edit also deleted the Project Planning
table by mistake; restored it from the staged copy.

**User:** can you add git ignore to all tex pdf generation files?

**Assistant:** Added the LaTeX build files to `.gitignore` (`.aux`, `.toc`, `.out`, `.nav`, `.snm`, `.synctex.gz`,
`.fdb_latexmk`, `.fls` and others). PDFs and logs were already ignored by `*.pdf` and `*.log`.

**User:** how many pages deliverable 2 had vs this one?

**Assistant:** Rebuilt Milestone 2 from source. Report 18 vs 18 pages; presentation 22 vs 28 slides; tests 12 or more
vs 8. The Milestone 2 tests print 21 logs that are not in the repository, so its exact length could not be rebuilt.

**User:** can you generate report for milesonte2?

**Assistant:** Built `deliverables/build/Milestone_2.pdf` (18 pages) and opened it.

**User:** okay, for contribution table for 3 make it exatly the same as 2

**Assistant:** Copied the Milestone 2 team section verbatim: "Unchanged from Milestone 1 … see the Milestone 1
report" and the GenAI paragraph, with no table. Noted that Milestone 3 asks for individual contributions, so a pointer
back may not fully meet it.

**User:** from project planning remove id

**Assistant:** Removed the ID column (REL-1, SL-1, …). The metrics table still said "open, SL-1"; changed it to
"open (Section 6)".

## Part 3: the presentation

---

**User:** I dont like slide 22 remove it, 17 and 18 as well and 15

**Assistant:** Removed "Clean data in, late events rejected", "A release reaches the mirror in two days", "Commits do
not announce a release" and "Checked against an independent computation"; 24 slides. Noted that slide 10 was titled
"Mirror health and data quality" but no longer showed data quality.

**User:** yes rename it to Mirror health, have you check milestone 2 presentation? are they comperable?

**Assistant:**
- Renamed the slide.
- **Comparison:** both decks use the same template, six sections and the "one idea per slide" style; Milestone 3 adds
  six dashboard screenshots.
- **Two differences worth fixing:** Milestone 3 no longer restates the problem ("What we want to know"), and its
  tests section was thinner than Milestone 2's four slides.

**User:** reload presentation to newer version and then we can talk

**Assistant:** Rebuilt and reopened it (24 slides).

**User:** add what we want to know slide

**Assistant:** Copied the Milestone 2 slide (Forecast load, Spot bots, Measure lag) as slide 2, in a new section "The
goal"; 25 slides.

---

**User:** my friend send me:

> 5 strona temporal join jest z hdfs a nie Kafki, tak powinno być? Okej widzę warto zrobić go na zielono.
>
> Bardzo fajna prezentacja ogólnie
>
> Co ja bym zrobil to może bym przeplatał Dashboard oraz to co się z niego nauczyliśmy
>
> Nie wiem też czy by nie sprubować z kilka slajdów bo 25 to wydaje się dużo
>
> Np 17 bym wywalił bo redundant. Oraz te o testach bym jakoś połączyl, zdania zamienił sloganami

, what do we think about this

**Assistant:**
- **Slide 5:** the temporal join reads Kafka, not HDFS, but the slide invites the misreading: the HDFS note sits right
  under the GitHub topic, and the readers do not look like Flink jobs. Proposed labelling them as Flink jobs, colouring
  each arrow like the topic it reads, and moving the HDFS note to the caption.
- **Agreed with the rest:** pair each screenshot with what it shows, cut to about 20 slides, drop "Four live views",
  merge the test slides into short slogans.
- **Plan:** finding-style screenshot titles; fold "The Polish mirror serves the world" into Geography; move "GitHub
  tells us late" before the temporal join; merge the two test slides and the two next-step slides; drop "Every night at
  02:00".

**User:** yes lets make it

**Assistant:**
- **20 slides**, in six sections: The goal; Since Milestone 2; What the data shows; Analytical module; Tests; Next
  steps.
- **Slide 5:** readers labelled "Flink …", green arrows from the clean topics and blue from the downloads topic;
  caption "They read Kafka and write Cassandra. Every topic is also archived to HDFS for the Spark jobs."
- **Screenshot titles state the finding:** "Overview: 1 M downloads, 1.5 TB in two weeks"; "Geography: 213 countries,
  only 1.6% from Poland"; "Mirror health: no server errors in 3.8 M requests"; "Version adoption: downloads peak 5
  days after a release". "Load comes from a few machines" follows Geography; "Open from anywhere" moved to Since
  Milestone 2.
- **Tests, one slide "281 tests pass, three known gaps":** six cards. Holds: 281/281 unit tests, compaction survives
  being killed mid-run, the job guard never runs two copies of a Flink job. Gaps: 2.9% of releases too late for the
  live view, up to 60 s counted twice after a restart, latency not measured. "The nightly batch layer is exact in each
  case."
- **Next steps, one slide:** "Real data for the models from 3 January" (heavy clients, load forecast, speed layer and
  dashboard on prod, latency and failure tests).

---

**User:** create conversation record

**Assistant:** Wrote this file.

Open:
- Nothing is committed yet. The unit test logs in `deliverables/test_logs/unit/` are ignored by `*.log` and need
  `git add -f`; the 8 figures in `deliverables/figures/` are untracked.
- The team section only points back to Milestone 1; Milestone 3 asks for each member's contributions.
- The step in daily volume on 13 Dec (from about 15k to 120–160k downloads a day) is not explained.
- No ML model has been evaluated on real data; 28 days of history arrive around 2027-01-03.
- On dev, the NameNode and the Schema Registry are down since the reboot; not touched in this session.
