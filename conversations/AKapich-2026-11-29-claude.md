# 2026-11-29/30 — ML module: choice of model, MLflow infrastructure, dev test

Conversation with Claude, except that local paths are replaced with `<repo>` and `<data-dir>`; replies are condensed. Context-compaction commands are left out.

---

**User:** Obecne zadanie to moduł ML, do monitorowania procesu MLflow,
Prognoza obciążenia, ew. nastepny model detekcja botów, w pierwszej kolejności focus na obciążenie

W MLflow artefakty w folderze na dysku, mlflow razem z resztą stacku. Oceń krytycznie setup, problemy z modelem + przejdźmy przezs pozostałe kluczowe decyzje architektoniczne

**Assistant:** Went through the open decisions. Looked at the data: in the 1-hour sample, 5,851 of 6,118 client IPs send one request and there is no User-Agent, so there is no ground truth for "bot". Proposed three labeling approaches: rules on signals kept out of the features, anomaly detection with a manual check, or labels from published cloud and CI IP ranges.

---

**User:** Na początek prognoza na następną godzinę?

**Assistant:** It simplifies the model, but a 1-hour forecast is only useful when computed every hour, and how Airflow starts Spark jobs is still open. Recommended a 1-hour model run once a day and chained over the next 24 hours.

---

**User:** Zanim decyzja dot. detali modelu, na nowym branchu feature/mlflow potrzebny ogólny setup infra

Stwórz plan implementacji do zatwierdzenia, przy decyzjach w planie opisz plusy i minusy

**Assistant:** Wrote the plan for PR I. After the user's review it added pinned versions (including the Python base image patch and scikit-learn's dependencies), a database-querying healthcheck, backup notes, and a list of conscious skips.

### Result

- `src/mlflow/Dockerfile`: `python:3.12.16-slim-bookworm`, `mlflow==3.18.0`, `psycopg[binary]==3.3.9` (SQLAlchemy 2.1 defaults to psycopg 3), uid 1000.
- `docker-compose.yml`: `mlflow-postgres` and `mlflow` (port 5000, artifacts served by the server). `mlflow:5000` added to the allowed hosts. Background GenAI job processes turned off: memory went from 1.9 GB to about 390 MB. The healthcheck queries the database, since `/health` returns 200 with Postgres down (tested).
- `src/spark/requirements.txt`: scikit-learn, scipy, joblib, threadpoolctl, skops and its dependencies, all pinned.
- `spark-mlflow-check`: logs a run, a model and a file, loads them back. Passed; data survived restarts.
- `deploy/`: stage/prod directories, MLflow in `up.sh`, `dev_clean.sh` and `inspect.sh`.
- README: MLflow, Spark packages, stage/prod setup, backup commands.

Model format question: *skops* (loading runs no code) or *cloudpickle* (no new packages). **Answer:** skops.

---

**User:** Dalej konieczne jest przetestowanie real time, obecnie poza Akirą

**Assistant:** The whole flow (generator → Kafka → Flink → HDFS/Cassandra, Spark, MLflow) can be tested in dev. Real traffic and stage/prod cannot. Flink rejects events older than 7 days, so old mirror logs would need a batch load straight to HDFS.

---

**User:** Testy e2e, dopiero w następnych krokach

btw estimated runtime testu?

**Assistant:** The 21 e2e cases cover acquisition only (no Spark or MLflow), take about 40–45 min with the `github` profile and overwrite tracked files in `deliverables/`. The dev test without them takes 15–25 min.

**User:** e2e na koniec

**Assistant:** Ran the dev test. Everything passed:

- `deploy/up.sh` brought the stack up healthy;
- `spark-mlflow-check` passed;
- the existing `spark-package-daily-downloads` job passed on the new Spark image (306 rows in Cassandra);
- all containers together use 7.8 GiB, MLflow about 430 MiB of that.

Two environment issues came up: a Kafka container with a zombie process (killed), and Git Bash rewriting container paths (`MSYS_NO_PATHCONV=1`).

---

**User:** przedstaw w markdownie zestawienie testów, testowane elementy + outcome, zwięzły opis

**Assistant:** Summary of the tests of PR I (dev):

| Test | Element tested | Outcome |
|---|---|---|
| Image build | `bigdata/mlflow` and `bigdata/spark` build; `import sklearn, mlflow.sklearn` in the Spark image | PASS |
| Server start | `mlflow` and `mlflow-postgres` healthy, `/health` 200, `experiments/search` 200 | PASS |
| Host filtering | request with an unknown `Host` header | PASS (403) |
| Connectivity check | `spark-mlflow-check`: run, metric, file and sklearn model logged through the server, loaded back and compared | PASS |
| Artifact proxying | artifacts under `mlflow-artifacts:/`, model stored as `model.skops` in the volume | PASS |
| Persistence | runs and artifacts after restarting `mlflow` and `mlflow-postgres` | PASS |
| DB-aware healthcheck | healthcheck fails with Postgres stopped (`/health` still 200), recovers after restart | PASS |
| Memory | `docker stats`: server about 390 MiB, Postgres about 45 MiB | PASS |
| `deploy/inspect.sh` | MLflow section lists experiments, runs, registered models with aliases | PASS |
| Backup commands | `pg_dump` of the database and copy of the artifacts | PASS |
| Compose config | valid for dev and with `deploy/stage.env` | PASS |
| Full stack | `deploy/up.sh` + log generator, all services healthy, data flowing to HDFS | PASS |
| Spark regression | existing `spark-package-daily-downloads` on the new Spark image, 306 rows in Cassandra | PASS |
| Stage/prod | directories, secrets, access via VM address | not tested (no access) |
| e2e suite (21 cases) | acquisition and pre-processing | postponed to PR II |

---

**User:** mlflow przestaje dzialac w trakcie joba dołącz taki testcase

**Assistant:** Ran `spark-mlflow-check` and stopped `mlflow` 7 s after the job started, while it was logging the model.

| Test | Element tested | Outcome |
|---|---|---|
| MLflow down during a job | job behavior when the server disappears mid-run | PASS with a finding: the job does fail (exit code 1, `MlflowException` … `Max retries exceeded`), but only after 854 s (about 14 min) of retries; the server came back healthy after `docker compose start mlflow` |

Finding: the client's default retries make a job hang for about 14 minutes before it fails. The model jobs should set `MLFLOW_HTTP_REQUEST_MAX_RETRIES` and `MLFLOW_HTTP_REQUEST_TIMEOUT` so a broken server fails the job (and later the Airflow task) within a minute or two.

---

**User:** nieprawidlowosci muszą prowadzić do szybszego zakończenia, do korekty

**Assistant:** Added two variables to the `spark-mlflow-check` service, so a broken server fails the job quickly instead of retrying for about 14 minutes:

```yaml
MLFLOW_HTTP_REQUEST_MAX_RETRIES: "3"
MLFLOW_HTTP_REQUEST_TIMEOUT: "30"
```

| Test | Element tested | Outcome |
|---|---|---|
| MLflow down during a job (rerun) | job behavior with the retry limits | PASS: exit code 1 after 95 s instead of 854 s |
| Connectivity check (rerun) | `spark-mlflow-check` with the server up | PASS |

The same variables go into the model job services in PR II. The fix is part of the commit "Add scikit-learn and MLflow check to Spark image".

---

**User:** Przetestujmy szybkie ubijanie procesu teraz po zmianie

**Assistant:** Reran the test on the committed state.

| Test | Element tested | Outcome |
|---|---|---|
| MLflow down during a job | `mlflow` stopped 7 s after the job started | PASS: exit code 1 (`MlflowException`) after 99 s, previously 854 s |
| Server recovery | `docker compose start mlflow` | PASS: healthy |
| Connectivity check | `spark-mlflow-check` with the server up | PASS |
