"""Heavy-client PoC: logistic regression and HGB vs the best single-feature rule.

Verdict "pass" when the lower bound of the 95% bootstrap CI of ΔPR-AUC (best model - rule),
resampled by /24 network, is >= MIN_DELTA (0.02).
Client = IP without the dev replay's `#<copy>`.

SPLIT: time (TRAIN_DAYS / VAL_DAYS) or source_session (whole /24 networks on one side).
POC_CONTROL: none, shuffle (permuted labels, must fail) or planted (label built from
PLANTED_FEATURES, must pass). Comma-separated; one MLflow run per split, control and seed.

Run: docker compose --profile spark-jobs run --rm spark-heavy-clients-poc
"""

import os
import sys
import zlib
from datetime import datetime, timezone

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_recall_curve, roc_auc_score
from sklearn.pipeline import Pipeline, make_pipeline
from sklearn.preprocessing import StandardScaler

import heavy_clients as hc

SOURCE = os.environ.get("HEAVY_CLIENTS_SOURCE", "hdfs://namenode:8020/data/clean/cran_mirror_logs")
EXPERIMENT = os.environ.get("MLFLOW_EXPERIMENT", "heavy-clients-poc")
TRAIN_DAYS = int(os.environ.get("TRAIN_DAYS", "21"))
VAL_DAYS = int(os.environ.get("VAL_DAYS", "7"))
TARGET_PRECISION = float(os.environ.get("TARGET_PRECISION", "0.8"))
MIN_POSITIVES = int(os.environ.get("MIN_POSITIVES", "30"))
BOOTSTRAP_SAMPLES = int(os.environ.get("BOOTSTRAP_SAMPLES", "1000"))
SEEDS = [int(s) for s in os.environ.get("SEEDS", os.environ.get("SEED", "42")).split(",")]
SPLITS = os.environ.get("SPLIT", "time").split(",")
CONTROLS = os.environ.get("POC_CONTROL", "none").split(",")
PLANTED_FEATURES = os.environ.get("PLANTED_FEATURES", "log_rate_per_min,hour_sin").split(",")
PLANTED_NOISE = float(os.environ.get("PLANTED_NOISE", "0.5"))
MIN_DELTA = float(os.environ.get("MIN_DELTA", "0.02"))
EXCLUDED_IPS = [ip.strip() for ip in os.environ.get("CRAN_EXCLUDED_IPS", "").split(",") if ip.strip()]
EXCLUDED_DAYS = [day.strip() for day in os.environ.get("EXCLUDED_DAYS", "").split(",") if day.strip()]
DAY_S = 86_400

FEATURES = list(hc.FEATURES)
EXAMPLE_COLUMNS = ["ip", "session_start", "decision_ts", "label", *FEATURES]
EXAMPLE_SCHEMA = "ip string, session_start double, decision_ts double, label int, " + ", ".join(
    f"{name} double" for name in FEATURES
)
RECALL_METRIC = f"recall_at_p{round(TARGET_PRECISION * 100)}"
# Written by this job to our own artifact store.
SKOPS_TRUSTED = {
    "hist_gradient_boosting": ["sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor"],
}


def iso(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def to_example(pdf):
    """applyInPandas: the requests of one session (within its horizon) -> 0 or 1 example."""
    pdf = pdf.sort_values("ts", kind="stable")
    requests = [
        hc.Request(t, ip, path, protocol, int(status), None if pd.isna(size) else int(size))
        for t, ip, path, protocol, status, size in zip(
            pdf["ts"], pdf["ip"], pdf["path"], pdf["protocol"], pdf["status"], pdf["bytes_sent"]
        )
    ]
    example = hc.session_example(requests)
    if example is None:
        return pd.DataFrame({c: pd.Series(dtype="object" if c == "ip" else "float64") for c in EXAMPLE_COLUMNS})
    decision_ts, feats, label = example
    row = {"ip": requests[0].ip, "session_start": requests[0].ts, "decision_ts": decision_ts,
           "label": int(label), **feats}
    return pd.DataFrame([row], columns=EXAMPLE_COLUMNS)


def build_examples(spark, window_start, cutoff):
    """One row per session that starts in [window_start, cutoff) and reaches its decision point."""
    read_from = datetime.fromtimestamp(window_start - DAY_S, tz=timezone.utc).strftime("%Y-%m-%d")
    requests = (
        spark.read.parquet(SOURCE)
        .where((F.col("dt") >= read_from) & ~F.col("ip").isin(EXCLUDED_IPS))
        .select("ip", F.col("event_ts").cast("timestamp").cast("double").alias("ts"),
                "path", "protocol", "status", "bytes_sent")
        .where(F.col("ts") < cutoff + hc.LABEL_HORIZON_S)
    )
    by_ip = Window.partitionBy("ip").orderBy("ts")
    gap = F.col("ts") - F.lag("ts").over(by_ip)
    session = Window.partitionBy("ip", "session_seq")
    sessions = (
        requests.withColumn("new_session", F.when(gap.isNull() | (gap > hc.SESSION_GAP_S), 1).otherwise(0))
        .withColumn("session_seq", F.sum("new_session").over(by_ip.rowsBetween(Window.unboundedPreceding, 0)))
        .withColumn("session_start", F.min("ts").over(session))
        .where(
            (F.col("ts") < F.col("session_start") + hc.LABEL_HORIZON_S)
            & (F.col("session_start") >= window_start)
            & (F.col("session_start") < cutoff)
        )
        .withColumn("n", F.count(F.lit(1)).over(session))
        .where(F.col("n") >= hc.DECISION_MIN_REQUESTS)
    )
    return (
        sessions.select("ip", "session_seq", "ts", "path", "protocol", "status", "bytes_sent")
        .groupBy("ip", "session_seq")
        .applyInPandas(to_example, schema=EXAMPLE_SCHEMA)
    )


def recall_at_precision(y, scores, target):
    precision, recall, _ = precision_recall_curve(y, scores)
    ok = precision >= target
    return float(recall[ok].max()) if ok.any() else 0.0


def evaluate(y, scores):
    return {
        "pr_auc": float(average_precision_score(y, scores)),
        "roc_auc": float(roc_auc_score(y, scores)),
        RECALL_METRIC: recall_at_precision(y, scores, TARGET_PRECISION),
    }


def best_single_rule(train):
    """(feature, direction, training PR-AUC) of the single feature that ranks best."""
    candidates = [
        (name, sign, average_precision_score(train["label"], sign * train[name]))
        for name in FEATURES
        for sign in (1, -1)
        if train[name].nunique() > 1
    ]
    return max(candidates, key=lambda c: c[2])


def bootstrap_delta(y, model_scores, base_scores, groups, rng):
    """95% interval of PR-AUC(model) - PR-AUC(baseline), resampling groups with replacement."""
    codes, _ = pd.factorize(groups)
    n_groups = codes.max() + 1
    deltas = []
    for _ in range(BOOTSTRAP_SAMPLES):
        weights = np.bincount(rng.integers(0, n_groups, n_groups), minlength=n_groups)[codes]
        if (weights * y).sum() == 0 or (weights * (1 - y)).sum() == 0:
            continue
        deltas.append(
            average_precision_score(y, model_scores, sample_weight=weights)
            - average_precision_score(y, base_scores, sample_weight=weights)
        )
    low, high = np.percentile(deltas, [2.5, 97.5])
    return float(low), float(high)


def client_key(ips):
    return ips.str.split("#", n=1).str[0]


def network_key(ips):
    return client_key(ips).str.rsplit(".", n=1).str[0]


def session_days(data):
    return pd.to_datetime(data["session_start"], unit="s").dt.strftime("%Y-%m-%d").rename("day")


def sessions_per_day(data):
    return data.groupby(session_days(data))["label"].agg(sessions="size", heavy="sum")


def split_examples(data, split, val_start, seed):
    if split == "time":
        return data[data["session_start"] < val_start], data[data["session_start"] >= val_start]
    # crc32: stable across processes, unlike hash().
    in_val = network_key(data["ip"]).map(
        lambda k: zlib.crc32(f"{seed}:{k}".encode()) % (TRAIN_DAYS + VAL_DAYS) < VAL_DAYS
    )
    return data[~in_val], data[in_val]


def planted_labels(data, rng):
    constant = [f for f in PLANTED_FEATURES if data[f].std() == 0]
    if constant:
        raise ValueError(f"PLANTED_FEATURES constant in this data: {constant}")
    z = sum((data[f] - data[f].mean()) / data[f].std() for f in PLANTED_FEATURES)
    score = z.to_numpy() + rng.normal(0, PLANTED_NOISE, len(data))
    return (score > np.quantile(score, 1 - data["label"].mean())).astype(int)


def apply_control(train, val, control, rng):
    train, val = train.copy(), val.copy()
    if control == "shuffle":
        train["label"] = rng.permutation(train["label"].to_numpy())
        val["label"] = rng.permutation(val["label"].to_numpy())
    elif control == "planted":
        both = pd.concat([train, val])
        both["label"] = planted_labels(both, rng)
        train, val = both.iloc[: len(train)], both.iloc[len(train):]
    elif control != "none":
        raise ValueError(f"unknown POC_CONTROL {control!r}")
    return train, val


def hyperparameters(model):
    return (model[-1] if isinstance(model, Pipeline) else model).get_params()


def feature_importance(models, X_val, y_val, seed):
    permutation = permutation_importance(models["hist_gradient_boosting"], X_val, y_val,
                                         scoring="average_precision", random_state=seed)
    return pd.DataFrame({
        "feature": FEATURES,
        "logistic_regression_coefficient": models["logistic_regression"][-1].coef_[0],
        "hgb_permutation_mean": permutation.importances_mean,
        "hgb_permutation_std": permutation.importances_std,
    }).sort_values("hgb_permutation_mean", ascending=False)


def comparison_table(results, deltas):
    lines = [f"| model | PR-AUC | ROC-AUC | recall @ precision {TARGET_PRECISION} | ΔPR-AUC vs baseline (95% CI) |",
             "|---|---|---|---|---|"]
    for name, m in results.items():
        d = deltas.get(name)
        ci = f"{d['delta']:+.3f} ({d['low']:+.3f} … {d['high']:+.3f})" if d else "—"
        lines.append(f"| {name} | {m['pr_auc']:.3f} | {m['roc_auc']:.3f} | {m[RECALL_METRIC]:.3f} | {ci} |")
    return "\n".join(lines)


def config_errors():
    errors = []
    if not os.environ.get("MLFLOW_TRACKING_URI"):
        errors.append("MLFLOW_TRACKING_URI is not set")
    errors += [f"unknown SPLIT {s!r}" for s in SPLITS if s not in ("time", "source_session")]
    errors += [f"unknown POC_CONTROL {c!r}" for c in CONTROLS if c not in ("none", "shuffle", "planted")]
    if "planted" in CONTROLS:
        errors += [f"unknown PLANTED_FEATURES entry {f!r}" for f in PLANTED_FEATURES if f not in FEATURES]
    return errors


def main():
    errors = config_errors()
    if errors:
        print("; ".join(errors), file=sys.stderr)
        return 1

    spark = (
        SparkSession.builder.appName("heavy_clients_poc")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.addPyFile(hc.__file__)
    log = spark._jvm.org.apache.logging.log4j.LogManager.getLogger("heavy_clients_poc")

    def info(message):
        log.info(message)

    try:
        return run(spark, info)
    finally:
        spark.stop()


def run(spark, info):
    bounds = (
        spark.read.parquet(SOURCE)
        .agg(F.min(F.col("event_ts").cast("timestamp").cast("double")),
             F.max(F.col("event_ts").cast("timestamp").cast("double")))
        .first()
    )
    if bounds[0] is None:
        print(f"no records in {SOURCE}", file=sys.stderr)
        return 1
    data_start, data_end = bounds
    cutoff = (data_end // 3600) * 3600 - hc.LABEL_HORIZON_S
    val_start = cutoff - VAL_DAYS * DAY_S
    window_start = val_start - TRAIN_DAYS * DAY_S
    if data_start > window_start - hc.SESSION_GAP_S:
        print(f"{SOURCE} covers {iso(data_start)} to {iso(data_end)}; {TRAIN_DAYS}+{VAL_DAYS} days "
              f"of sessions need data from {iso(window_start - hc.SESSION_GAP_S)}", file=sys.stderr)
        return 1
    info(f"Sessions from {iso(window_start)}; validation from {iso(val_start)} to {iso(cutoff)}")

    data = build_examples(spark, window_start, cutoff).toPandas()
    data = data[~session_days(data).isin(EXCLUDED_DAYS)]
    if data.empty:
        print("no session reached its decision point", file=sys.stderr)
        return 1
    info(f"Examples: {len(data)} sessions, {int(data['label'].sum())} heavy, "
         f"{client_key(data['ip']).nunique()} clients")

    mlflow.set_experiment(EXPERIMENT)
    params = {
        "source": SOURCE, "train_from": iso(window_start), "val_from": iso(val_start),
        "val_to": iso(cutoff), "train_days": TRAIN_DAYS, "val_days": VAL_DAYS,
        "target_precision": TARGET_PRECISION, "min_positives": MIN_POSITIVES,
        "bootstrap_samples": BOOTSTRAP_SAMPLES, "min_delta": MIN_DELTA,
        "excluded_ips": ",".join(EXCLUDED_IPS), "excluded_days": ",".join(EXCLUDED_DAYS),
        **{name: getattr(hc, name) for name in (
            "SESSION_GAP_S", "DECISION_MIN_REQUESTS", "DECISION_MIN_AGE_S", "LABEL_HORIZON_S",
            "LABEL_MIN_REQUESTS", "LABEL_MIN_WINDOWS", "WINDOW_S")},
    }
    verdicts = {}
    for split in SPLITS:
        for control in CONTROLS:
            for seed in SEEDS:
                train, val = split_examples(data, split, val_start, seed)
                c_train, c_val = apply_control(train, val, control, np.random.default_rng(seed))
                verdict = evaluate_and_log(c_train, c_val, split, control, seed, params, info)
                verdicts.setdefault((split, control), []).append(verdict)
    for (split, control), vs in verdicts.items():
        info(f"Summary split={split} control={control}: " + ", ".join(
            f"{v} {vs.count(v)}/{len(vs)}" for v in ("pass", "fail", "inconclusive") if v in vs))
    return 0


def evaluate_and_log(train, val, split, control, seed, params, info):
    counts = {
        "train_sessions": len(train), "train_positives": int(train["label"].sum()),
        "val_sessions": len(val), "val_positives": int(val["label"].sum()),
        "train_clients": client_key(train["ip"]).nunique(), "val_clients": client_key(val["ip"]).nunique(),
    }
    label = f"split={split} control={control} seed={seed}"
    with mlflow.start_run(run_name=f"poc {label}"):
        mlflow.set_tags({"split": split, "control": control, "seed": seed})
        mlflow.log_params({**params, "split": split, "control": control, "seed": seed})
        if control == "planted":
            mlflow.log_params({"planted_features": ",".join(PLANTED_FEATURES), "planted_noise": PLANTED_NOISE})
        mlflow.log_metrics({**counts, "val_base_rate": counts["val_positives"] / max(len(val), 1)})
        mlflow.log_text(sessions_per_day(pd.concat([train, val])).to_csv(), "sessions_per_day.csv")

        if min(counts["train_positives"], counts["val_positives"]) < MIN_POSITIVES:
            mlflow.set_tag("verdict", "inconclusive")
            info(f"{label}: inconclusive (fewer than {MIN_POSITIVES} heavy sessions in training or validation)")
            return "inconclusive"

        X_train, y_train = train[FEATURES], train["label"].to_numpy()
        X_val, y_val = val[FEATURES], val["label"].to_numpy()
        rule_feature, rule_sign, rule_train_ap = best_single_rule(train)
        mlflow.log_params({"baseline_feature": rule_feature, "baseline_direction": rule_sign})

        models = {
            "logistic_regression": make_pipeline(
                StandardScaler(), LogisticRegression(class_weight="balanced", max_iter=5000)
            ),
            "hist_gradient_boosting": HistGradientBoostingClassifier(class_weight="balanced", random_state=seed),
        }
        scores = {"baseline": rule_sign * X_val[rule_feature].to_numpy()}
        for name, model in models.items():
            model.fit(X_train, y_train)
            scores[name] = model.predict_proba(X_val)[:, 1]
        results = {name: evaluate(y_val, s) for name, s in scores.items()}

        rng = np.random.default_rng(seed)
        networks = network_key(val["ip"]).to_numpy()
        deltas = {}
        for name in models:
            low, high = bootstrap_delta(y_val, scores[name], scores["baseline"], networks, rng)
            deltas[name] = {"delta": results[name]["pr_auc"] - results["baseline"]["pr_auc"],
                            "low": low, "high": high}
            mlflow.log_metrics({f"delta_pr_auc_{name}": deltas[name]["delta"],
                                f"delta_pr_auc_{name}_ci_low": low, f"delta_pr_auc_{name}_ci_high": high})

        for name, metrics in results.items():
            with mlflow.start_run(run_name=name, nested=True):
                mlflow.log_metrics(metrics)
                if name == "baseline":
                    mlflow.log_params({"feature": rule_feature, "direction": rule_sign})
                    mlflow.log_metric("train_pr_auc", rule_train_ap)
                else:
                    mlflow.log_params(hyperparameters(models[name]))
                if name != "baseline" and control == "none":
                    mlflow.sklearn.log_model(
                        models[name], name="model",
                        signature=infer_signature(X_val.head(), scores[name][:5]),
                        skops_trusted_types=SKOPS_TRUSTED.get(name),
                    )

        if control == "none":
            importance = feature_importance(models, X_val, y_val, seed)
            mlflow.log_text(importance.to_csv(index=False), "feature_importance.csv")

        best = max(models, key=lambda m: results[m]["pr_auc"])
        verdict = "pass" if deltas[best]["low"] >= MIN_DELTA else "fail"
        mlflow.set_tags({"verdict": verdict, "best_model": best})
        table = comparison_table(results, deltas)
        mlflow.log_text(table, "comparison.md")
        mlflow.log_dict({"counts": counts, "baseline_feature": rule_feature, "results": results,
                         "deltas": deltas, "verdict": verdict, "best_model": best}, "comparison.json")
        info(f"{label} {counts}; baseline rule {rule_feature} ({rule_sign:+d})\n{table}")
        info(f"{label}: {verdict} (best model {best}, ΔPR-AUC {deltas[best]['delta']:+.3f}, "
             f"95% CI {deltas[best]['low']:+.3f} … {deltas[best]['high']:+.3f})")
    return verdict


if __name__ == "__main__":
    sys.exit(main())
