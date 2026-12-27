"""Tests of heavy_clients_poc.py. Skipped without PySpark and MLflow; run as in test_aggregates.py."""

from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("pyspark")
pytest.importorskip("mlflow")

from pyspark.sql import SparkSession  # noqa: E402
from sklearn.ensemble import HistGradientBoostingClassifier  # noqa: E402
from sklearn.linear_model import LogisticRegression  # noqa: E402
from sklearn.pipeline import make_pipeline  # noqa: E402
from sklearn.preprocessing import StandardScaler  # noqa: E402

import heavy_clients_poc as poc  # noqa: E402

T0 = datetime(2026, 12, 13, tzinfo=timezone.utc).timestamp()


def test_excluded_ips_give_no_examples(tmp_path, monkeypatch):
    spark = (
        SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC")
        .config("spark.eventLog.enabled", "false").config("spark.ui.enabled", "false").getOrCreate()
    )
    rows = [(ip, datetime.fromtimestamp(T0 + 60 * i, tz=timezone.utc), "/", "HTTP/1.1", 200, 10, "2026-12-13")
            for ip in ("10.0.0.1", "10.0.0.2") for i in range(20)]
    schema = "ip string, event_ts timestamp, path string, protocol string, status int, bytes_sent long, dt string"
    source = f"file://{tmp_path}/log"
    spark.createDataFrame(rows, schema).write.partitionBy("dt").parquet(source)
    monkeypatch.setattr(poc, "SOURCE", source)
    monkeypatch.setattr(poc, "EXCLUDED_IPS", ["10.0.0.1"])
    examples = poc.build_examples(spark, T0, T0 + 7200).toPandas()
    spark.stop()
    assert examples["ip"].tolist() == ["10.0.0.2"]
    assert examples["label"].tolist() == [1]


def test_sessions_per_day():
    data = pd.DataFrame({"session_start": [T0, T0 + 86_399, T0 + 86_400], "label": [1, 0, 1]})
    daily = poc.sessions_per_day(data)
    assert daily.to_dict("index") == {
        "2026-12-13": {"sessions": 2, "heavy": 1},
        "2026-12-14": {"sessions": 1, "heavy": 1},
    }


def test_source_session_split_depends_on_seed_and_keeps_clients_together():
    data = pd.DataFrame({"ip": [f"10.0.0.{i}#{copy}" for i in range(200) for copy in range(2)]})
    validation = []
    for seed in (1, 2):
        train, val = poc.split_examples(data, "source_session", 0, seed)
        clients = set(poc.client_key(val["ip"]))
        assert clients and clients.isdisjoint(poc.client_key(train["ip"]))
        validation.append(clients)
    assert validation[0] != validation[1]


def test_feature_importance_ranks_the_informative_feature_first():
    rng = np.random.default_rng(0)
    X = pd.DataFrame(rng.normal(size=(400, len(poc.FEATURES))), columns=poc.FEATURES)
    y = (X["share_web"] > 0).astype(int).to_numpy()
    models = {
        "logistic_regression": make_pipeline(StandardScaler(), LogisticRegression()).fit(X, y),
        "hist_gradient_boosting": HistGradientBoostingClassifier(random_state=0).fit(X, y),
    }
    table = poc.feature_importance(models, X, y, seed=0)
    assert table["feature"].iloc[0] == "share_web"
    assert table.loc[table["logistic_regression_coefficient"].abs().idxmax(), "feature"] == "share_web"
