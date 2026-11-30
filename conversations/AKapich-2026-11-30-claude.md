# 2026-11-30 — ML module: from load forecasting to early detection of heavy clients, PoC

Conversation with Claude, except that local paths are replaced with `<repo>`. User messages are selected and quoted verbatim; some exchanges are left out. Replies are condensed.

---

**User:** dalsza część implementacji, stworzenie modelu w module ML
ustalenia

* wstępnie model prognoza obciazenia, 1h, job raz dziennie liczy prognoze dla kolejnych 24h
* load = zapytania/h z cran mirror logs clean + bajty

modele na początek - moze byc regresja logistyczna + ridge, jako alternatywa jakiś gradient boosting

* dotychczasowe ustalenia kontekstowe

przeanalizuj codebase i przejdź przez pozostałe decyzje jakie zostały do podjęcia

**Assistant:** Reviewed the code and the Milestone 2 report. Main findings:

- The log generator replays random lines of the 1-hour sample as a flat Poisson stream (~4 requests/s). It has no daily or weekly pattern, and dev has no weeks of history.
- Logistic regression is a classifier, and the target here is a count.
- Airflow cannot start Spark job containers yet.

Asked questions:

1. **Multi-step strategy?** Options: *direct day-ahead* (recommended); *recursive 1 h chain*; *horizon as a feature*. **Answer:** direct day-ahead.
2. **Models?** Options: *seasonal naive + Ridge + HistGradientBoosting* (recommended); *Poisson GLM instead of Ridge*; *all of them*. **Answer:** naive + Ridge + HGB.

Then explained:

- No model learns a cycle it has not seen. With only our own data, the options are a cold start on the live stream, with the naive model as champion until a trained model beats it, and the mirror's rotated logs if they exist.
- The codebase already chose one-off submitter containers for the Spark driver, and the trigger is still open. Given that choice, the only fit is DockerOperator, preferably behind a socket proxy. This is a team decision.

Also proposed defaults for the rest: empty hours are missing data, not 0; a fail-fast data gate; an `@champion` alias; Cassandra outputs.

---

**User:** Alternatywnie wczesne wykrywanie problematycznych źródeł ruchu

**Assistant:** Described the design:

- A session is one IP; a gap of more than 30 min starts a new one.
- The model scores the session at a decision point early in the session.
- The label is the session's first hour.
- Logistic regression and HGB are compared with a rule baseline, with a time-based split and PR-AUC.
- Batch scoring comes first; Flink inference comes later and needs the Flink owner. The Flink image has Python 3.10, like Spark.

On the sample, heavy clients send most of their load after the decision point. Then listed the risks of the defaults: NAT, legitimate installs, thresholds taken from 1 h of data, a looped sample in dev, and a 2-day validation.

---

**User:** co z użytkownikami którzy będą instalować pakiety z dużą liczbą dependencji?

**Assistant:** Under a plain "≥10 requests" label, an install of tidyverse counts as heavy. Proposed a label that counts sustained traffic only, and a separate limit on short bursts. For comparison, Bioconductor allows 3,000 packages per 10 min and P3M about 2,000 requests per 5 min. No 429 status appears in our sample.

---

**User:** Ruch rozłożony w czasie ma więcej sensu, instalacje powinny być wykluczone z detekcji

**Assistant:** Checked on the sample:

- **Label:** at least 10 requests within 60 min, spread over at least 3 different 5-min windows.
- **Decision point:** at least 3 requests and at least 5 min of session age. A pure burst is never scored.
- **Positives:** 13 instead of 21. Sustained clients make up 10% of requests and 7% of bytes.

---

**User:** Czy walidacja nie powinna być na dłuższym okresie?

**Assistant:** Yes. Proposed 7 days of validation within 28 days, so validation covers a full week, plus a minimum margin before a model can be promoted. The cost is about 4 weeks of data before the first model.

---

**User:** Jak uwzględnić instalacje w sposób poboczny?

**Assistant:** First, a correction: the short sessions dropped by the label were R installer downloads (92 MB), not package installs. Package installs account for 4% of bytes. Proposed handling installs on the side: a batch view of install episodes, a burst limit set from that view, install counts as model features, and repeated downloads as an "avoidable load" metric (8.3% of bytes).

---

**User:** Limit na pojedynczą serię ustawiony na p99 rozmiaru instalacji z tego widoku (w próbce największa miała 25 plików)

Walidacja ustawiona jako 7/28

Potrzebny test poc czy model ma sens względem prostego baseline

Zaimplementuj, uprzednio zadaj istotne pytania

**Assistant:** Asked four questions:

1. **Data for the PoC?** **Answer:** dev now, real logs later.
2. **Scope?** **Answer:** the PoC first, production after the verdict.
3. **Criterion?** **Answer:** PR-AUC with a 95% bootstrap interval of the difference that excludes 0.
4. **Baseline?** **Answer:** the best single-feature rule.

Implemented:

- `src/spark/jobs/heavy_clients.py`: sessions, decision point, label and 28 features, in pure Python, so Flink can reuse them. 13 unit tests in `src/spark/tests`. On the sample it gives 73 scored sessions and 13 positives, matching the analysis.
- `src/spark/jobs/backfill_cran_logs.py`: loads logs into clean Parquet, bypassing Flink's 7-day limit. In dev mode it replays the sample's sessions into every hour of 30 days, with new client addresses for each copy. It refuses to write synthetic data into the real clean zone. Run: 4,280,975 records, 0 rejected, 4 min.
- `src/spark/jobs/heavy_clients_poc.py`: sessions in Spark, then examples built with `applyInPandas`. The baseline, logistic regression and HGB are compared on a 21/7 split with a client-level bootstrap. Results go to MLflow (`heavy-clients-poc`) as a parent run with one nested run per model, plus a `verdict` tag.
- `docker-compose.yml`: services `spark-backfill-cran-logs` and `spark-heavy-clients-poc`.

Ran the PoC on the dev history. The first result, a pass, came from HGB memorizing the replayed sample. Added controls (`SPLIT=time|source_session`, `POC_CONTROL=none|shuffle|planted`, `SEEDS`) and a pass threshold: the 95% CI lower bound of ΔPR-AUC must be at least `MIN_DELTA` = 0.02. Results over 5 seeds:

| Split | Control | Verdict |
|---|---|---|
| time | shuffle | 5/5 fail |
| source_session | shuffle | 5/5 fail |
| both | planted | 5/5 pass |
| source_session | none | 5/5 fail (only 73 source clients) |
| time | none | 5/5 pass (memorization) |

The evaluation works, but the real verdict needs the mirror's logs.
