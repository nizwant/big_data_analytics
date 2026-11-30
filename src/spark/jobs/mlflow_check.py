"""MLflow smoke test, run from the Spark image.

Logs a run (param, metric, text file, small sklearn model) to MLFLOW_TRACKING_URI in the
experiment connectivity-check, then loads the model and the file back and compares them.
Nothing is registered. Exits non-zero on failure.

Run: docker compose --profile spark-jobs run --rm spark-mlflow-check
"""

import os
import sys
from datetime import datetime, timezone

import mlflow
import mlflow.sklearn
import pandas as pd
from mlflow.models import infer_signature
from sklearn.linear_model import LogisticRegression

EXPERIMENT = "connectivity-check"


def main() -> int:
    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI")
    if not tracking_uri:
        print("MLFLOW_TRACKING_URI is not set", file=sys.stderr)
        return 1
    print(f"MLflow server: {tracking_uri} (client {mlflow.__version__})")

    mlflow.set_experiment(EXPERIMENT)
    features = pd.DataFrame({"x": [0.0, 1.0, 2.0, 3.0]})
    labels = [0, 0, 1, 1]
    model = LogisticRegression().fit(features, labels)
    predictions = model.predict(features)
    marker = f"connectivity check at {datetime.now(timezone.utc).isoformat()}"

    with mlflow.start_run() as run:
        mlflow.log_param("check", "connectivity")
        mlflow.log_metric("train_accuracy", model.score(features, labels))
        mlflow.log_text(marker, "check.txt")
        model_info = mlflow.sklearn.log_model(
            model, name="model", signature=infer_signature(features, predictions)
        )
    run_id = run.info.run_id
    print(f"logged run {run_id}, artifacts at {run.info.artifact_uri}, model {model_info.model_uri}")

    # Any other scheme means clients write to storage directly.
    if not run.info.artifact_uri.startswith("mlflow-artifacts:"):
        print("artifacts are not proxied (expected an mlflow-artifacts:/ URI)", file=sys.stderr)
        return 1

    loaded = mlflow.pyfunc.load_model(model_info.model_uri)
    if list(loaded.predict(features)) != list(predictions):
        print("loaded model predicts differently", file=sys.stderr)
        return 1
    print("model loaded back, predictions match")

    if mlflow.artifacts.load_text(f"runs:/{run_id}/check.txt") != marker:
        print("artifact read back differs", file=sys.stderr)
        return 1
    print("artifact read back, content matches")

    print(f"MLflow check passed: run {run_id} in experiment {EXPERIMENT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
