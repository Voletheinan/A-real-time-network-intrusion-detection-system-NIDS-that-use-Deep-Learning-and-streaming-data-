from __future__ import annotations

import json
import math
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Iterable

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import tensorflow as tf
import yaml
from pymongo import MongoClient
from sklearn.metrics import (
    accuracy_score,
    classification_report,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
APP_ROOT = REPO_ROOT / "NIDS-RealTime-System"

if str(APP_ROOT) not in sys.path:
    sys.path.insert(0, str(APP_ROOT))


def load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        payload = yaml.safe_load(fh) or {}
    if not isinstance(payload, dict):
        raise ValueError(f"Expected YAML mapping at {path}")
    return payload


def load_model_metadata(metadata_path: Path) -> dict[str, Any]:
    return json.loads(metadata_path.read_text(encoding="utf-8"))


def discover_existing_evaluation_assets(root: Path | None = None) -> pd.DataFrame:
    root = root or REPO_ROOT
    records: list[dict[str, Any]] = []
    patterns = [
        "Data/*.ipynb",
        "processed_data/*.png",
        "Data/models/*.png",
        "Data/models/*.json",
        "NIDS-RealTime-System/pipeline/artifacts/*.parquet",
    ]
    for pattern in patterns:
        for path in root.glob(pattern):
            records.append(
                {
                    "path": str(path.relative_to(root)),
                    "size_mb": round(path.stat().st_size / (1024 * 1024), 3),
                }
            )
    if not records:
        return pd.DataFrame(columns=["path", "size_mb"])
    return pd.DataFrame(records).sort_values("path").reset_index(drop=True)


def infer_benign_class_ids(label_names: Iterable[str]) -> set[int]:
    benign_candidates = {"benign", "normal", "normal traffic"}
    benign_ids = {
        idx
        for idx, raw_name in enumerate(label_names)
        if str(raw_name).strip().lower() in benign_candidates
    }
    return benign_ids or {0}


def _reshape_for_model(model: tf.keras.Model, features: np.ndarray) -> np.ndarray:
    input_shape = getattr(model, "input_shape", None)
    if isinstance(input_shape, list):
        input_shape = input_shape[0]

    if isinstance(input_shape, tuple) and len(input_shape) == 3:
        expected_timesteps = input_shape[1]
        expected_features = input_shape[2]
        n_features = features.shape[1]

        if expected_timesteps == n_features and expected_features == 1:
            return features.reshape((features.shape[0], n_features, 1))
        if expected_timesteps == 1 and expected_features == n_features:
            return features.reshape((features.shape[0], 1, n_features))

    return features.reshape((features.shape[0], 1, features.shape[1]))


def load_test_frame(
    dataset_path: Path,
    feature_cols: list[str],
    *,
    sample_size: int | None = None,
    random_state: int = 42,
) -> pd.DataFrame:
    usecols = list(dict.fromkeys([*feature_cols, "label", "label_name"]))
    frame = pd.read_csv(dataset_path, usecols=usecols)

    if sample_size and sample_size < len(frame.index):
        grouped = []
        for _, group in frame.groupby("label", group_keys=False):
            frac = sample_size / max(len(frame.index), 1)
            n = max(1, int(round(len(group.index) * frac)))
            grouped.append(group.sample(n=min(n, len(group.index)), random_state=random_state))
        frame = pd.concat(grouped, ignore_index=True).sample(frac=1.0, random_state=random_state)

    return frame.reset_index(drop=True)


def _binary_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> dict[str, float]:
    return {
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "precision": float(precision_score(y_true, y_pred, zero_division=0)),
        "recall": float(recall_score(y_true, y_pred, zero_division=0)),
        "f1_score": float(f1_score(y_true, y_pred, zero_division=0)),
    }


def evaluate_model_on_test_set(
    *,
    dataset_path: Path,
    model_path: Path,
    metadata_path: Path,
    sample_size: int | None = None,
    random_state: int = 42,
) -> dict[str, Any]:
    metadata = load_model_metadata(metadata_path)
    feature_cols = metadata.get("feature_cols") or metadata.get("feature_columns")
    if not isinstance(feature_cols, list) or not feature_cols:
        raise ValueError("Model metadata must contain feature_cols or feature_columns")

    label_names = metadata.get("label_names", [])
    if not isinstance(label_names, list) or not label_names:
        unique_labels = sorted(pd.read_csv(dataset_path, usecols=["label"])["label"].unique().tolist())
        label_names = [f"class_{label}" for label in unique_labels]

    frame = load_test_frame(
        dataset_path,
        feature_cols=[str(col) for col in feature_cols],
        sample_size=sample_size,
        random_state=random_state,
    )

    model = tf.keras.models.load_model(model_path)
    x = frame[feature_cols].to_numpy(dtype=np.float32)
    y_true = frame["label"].astype(int).to_numpy()
    tensor = _reshape_for_model(model, x)
    probs = model.predict(tensor, verbose=0)
    y_pred = np.argmax(probs, axis=1).astype(int)

    overall_metrics = pd.DataFrame(
        [
            {
                "metric": "accuracy",
                "value": float(accuracy_score(y_true, y_pred)),
            },
            {
                "metric": "precision_macro",
                "value": float(precision_score(y_true, y_pred, average="macro", zero_division=0)),
            },
            {
                "metric": "recall_macro",
                "value": float(recall_score(y_true, y_pred, average="macro", zero_division=0)),
            },
            {
                "metric": "f1_macro",
                "value": float(f1_score(y_true, y_pred, average="macro", zero_division=0)),
            },
            {
                "metric": "precision_weighted",
                "value": float(precision_score(y_true, y_pred, average="weighted", zero_division=0)),
            },
            {
                "metric": "recall_weighted",
                "value": float(recall_score(y_true, y_pred, average="weighted", zero_division=0)),
            },
            {
                "metric": "f1_weighted",
                "value": float(f1_score(y_true, y_pred, average="weighted", zero_division=0)),
            },
        ]
    )

    report_dict = classification_report(
        y_true,
        y_pred,
        target_names=label_names,
        output_dict=True,
        zero_division=0,
    )
    multiclass_report = (
        pd.DataFrame(report_dict)
        .transpose()
        .reset_index()
        .rename(columns={"index": "label"})
    )

    multiclass_cm = confusion_matrix(y_true, y_pred, labels=list(range(len(label_names))))

    benign_ids = infer_benign_class_ids(label_names)
    benign_id = sorted(benign_ids)[0]
    y_true_binary = np.where(np.isin(y_true, list(benign_ids)), 0, 1)
    y_pred_binary = np.where(np.isin(y_pred, list(benign_ids)), 0, 1)
    attack_score = 1.0 - probs[:, benign_id] if benign_id < probs.shape[1] else y_pred_binary.astype(float)

    binary_metrics = pd.DataFrame(
        [{"metric": key, "value": value} for key, value in _binary_metrics(y_true_binary, y_pred_binary).items()]
    )
    binary_report = (
        pd.DataFrame(
            classification_report(
                y_true_binary,
                y_pred_binary,
                target_names=["benign", "attack"],
                output_dict=True,
                zero_division=0,
            )
        )
        .transpose()
        .reset_index()
        .rename(columns={"index": "label"})
    )
    binary_cm = confusion_matrix(y_true_binary, y_pred_binary, labels=[0, 1])

    prediction_frame = frame.copy()
    prediction_frame["predicted_class_id"] = y_pred
    prediction_frame["predicted_label"] = [label_names[idx] if idx < len(label_names) else str(idx) for idx in y_pred]
    prediction_frame["attack_score"] = attack_score
    prediction_frame["predicted_binary"] = y_pred_binary
    prediction_frame["label_binary"] = y_true_binary

    return {
        "metadata": metadata,
        "feature_cols": feature_cols,
        "label_names": label_names,
        "overall_metrics": overall_metrics,
        "multiclass_report": multiclass_report,
        "multiclass_confusion_matrix": multiclass_cm,
        "binary_metrics": binary_metrics,
        "binary_report": binary_report,
        "binary_confusion_matrix": binary_cm,
        "predictions": prediction_frame,
    }


def plot_confusion_matrix(cm: np.ndarray, labels: list[str], title: str) -> plt.Figure:
    fig, ax = plt.subplots(figsize=(7, 5))
    im = ax.imshow(cm, cmap="Blues")
    ax.set_title(title)
    ax.set_xlabel("Predicted label")
    ax.set_ylabel("True label")
    ax.set_xticks(range(len(labels)))
    ax.set_yticks(range(len(labels)))
    ax.set_xticklabels(labels, rotation=45, ha="right")
    ax.set_yticklabels(labels)

    max_value = float(cm.max()) if cm.size else 0.0
    threshold = max_value / 2.0 if max_value else 0.0
    for row in range(cm.shape[0]):
        for col in range(cm.shape[1]):
            ax.text(
                col,
                row,
                int(cm[row, col]),
                ha="center",
                va="center",
                color="white" if cm[row, col] > threshold else "black",
            )
    fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04)
    fig.tight_layout()
    return fig


def _load_app_config(config_path: Path) -> dict[str, Any]:
    return load_yaml(config_path)


def fetch_runtime_collections(
    *,
    config_path: Path | None = None,
    limit: int | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    config_path = config_path or (APP_ROOT / "configs" / "system_config.yaml")
    config = _load_app_config(config_path)
    mongo_cfg = config.get("mongodb", {})
    uri = mongo_cfg.get("uri", "mongodb://admin:password@localhost:27018/nids?authSource=admin")
    database = mongo_cfg.get("database", "nids")
    predictions_collection = mongo_cfg.get("predictions_collection", "predictions")
    incidents_collection = mongo_cfg.get("security_incidents_collection", "security_incidents")

    client = MongoClient(uri, serverSelectionTimeoutMS=3000)
    client.admin.command("ping")
    db = client[database]

    prediction_cursor = db[predictions_collection].find({}, {"_id": 0})
    incident_cursor = db[incidents_collection].find({}, {"_id": 0})
    if limit:
        prediction_cursor = prediction_cursor.limit(limit)
        incident_cursor = incident_cursor.limit(limit)

    predictions = pd.DataFrame(list(prediction_cursor))
    incidents = pd.DataFrame(list(incident_cursor))
    client.close()
    return predictions, incidents


def _safe_datetime(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, errors="coerce", utc=True)


def summarize_latency(frame: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for column in columns:
        if column not in frame.columns:
            continue
        values = pd.to_numeric(frame[column], errors="coerce").dropna()
        if values.empty:
            continue
        rows.append(
            {
                "metric": column,
                "count": int(values.count()),
                "mean_ms": float(values.mean()),
                "median_ms": float(values.median()),
                "p95_ms": float(values.quantile(0.95)),
                "max_ms": float(values.max()),
            }
        )
    return pd.DataFrame(rows)


def summarize_throughput(frame: pd.DataFrame, *, timestamp_col: str = "processed_at") -> tuple[pd.DataFrame, pd.Series]:
    if timestamp_col not in frame.columns:
        raise ValueError(f"Column '{timestamp_col}' not available for throughput calculation")

    timestamps = _safe_datetime(frame[timestamp_col]).dropna().sort_values()
    if timestamps.empty:
        raise ValueError(f"No valid timestamps in column '{timestamp_col}'")

    if len(timestamps.index) == 1:
        window_seconds = 1.0
    else:
        window_seconds = max((timestamps.iloc[-1] - timestamps.iloc[0]).total_seconds(), 1.0)

    per_second = timestamps.dt.floor("s").value_counts().sort_index()
    summary = pd.DataFrame(
        [
            {
                "total_records": int(len(timestamps.index)),
                "observation_window_seconds": float(window_seconds),
                "average_records_per_second": float(len(timestamps.index) / window_seconds),
                "peak_records_per_second": int(per_second.max()),
                "median_records_per_second": float(per_second.median()),
            }
        ]
    )
    return summary, per_second


def evaluate_runtime_predictions(
    predictions: pd.DataFrame,
    *,
    benign_values: set[str] | None = None,
) -> dict[str, Any]:
    if predictions.empty:
        raise ValueError("Predictions DataFrame is empty")

    benign_values = benign_values or {"benign", "normal", "normal traffic"}
    working = predictions.copy()

    if "predicted_label" in working.columns:
        predicted_label = working["predicted_label"].astype(str).str.lower()
        working["predicted_binary"] = np.where(predicted_label.isin(benign_values), 0, 1)
    elif "is_attack" in working.columns:
        working["predicted_binary"] = np.where(working["is_attack"].astype(bool), 1, 0)
    else:
        raise ValueError("Predictions data must contain 'predicted_label' or 'is_attack'")

    if "ground_truth_label" in working.columns:
        truth = pd.to_numeric(working["ground_truth_label"], errors="coerce")
    elif "label" in working.columns:
        truth = pd.to_numeric(working["label"], errors="coerce")
    else:
        truth = pd.Series(dtype=float)

    labeled = working.loc[truth.notna()].copy()
    if not labeled.empty:
        y_true = np.where(pd.to_numeric(labeled["ground_truth_label"] if "ground_truth_label" in labeled.columns else labeled["label"], errors="coerce").fillna(0).astype(int) == 0, 0, 1)
        y_pred = labeled["predicted_binary"].astype(int).to_numpy()
        binary_metrics = pd.DataFrame(
            [{"metric": key, "value": value} for key, value in _binary_metrics(y_true, y_pred).items()]
        )
        binary_cm = confusion_matrix(y_true, y_pred, labels=[0, 1])
    else:
        binary_metrics = pd.DataFrame(columns=["metric", "value"])
        binary_cm = np.zeros((2, 2), dtype=int)

    latency_summary = summarize_latency(
        working,
        columns=["inference_latency_ms", "decision_processing_time_ms", "e2e_latency_ms"],
    )

    throughput_summary, throughput_series = summarize_throughput(
        working,
        timestamp_col="processed_at" if "processed_at" in working.columns else "event_time",
    )

    return {
        "records": working,
        "labeled_records": labeled,
        "binary_metrics": binary_metrics,
        "binary_confusion_matrix": binary_cm,
        "latency_summary": latency_summary,
        "throughput_summary": throughput_summary,
        "throughput_series": throughput_series,
    }


def plot_throughput(per_second: pd.Series, title: str = "Throughput by second") -> plt.Figure:
    fig, ax = plt.subplots(figsize=(10, 4))
    per_second.sort_index().plot(ax=ax, marker="o")
    ax.set_title(title)
    ax.set_xlabel("Timestamp")
    ax.set_ylabel("Records / second")
    ax.grid(True, linestyle="--", alpha=0.3)
    fig.tight_layout()
    return fig


def plot_latency_histogram(frame: pd.DataFrame, column: str, title: str) -> plt.Figure:
    values = pd.to_numeric(frame[column], errors="coerce").dropna()
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.hist(values, bins=min(30, max(10, int(math.sqrt(max(len(values.index), 1))))), color="#2563eb", alpha=0.8)
    ax.set_title(title)
    ax.set_xlabel("Latency (ms)")
    ax.set_ylabel("Frequency")
    ax.grid(True, linestyle="--", alpha=0.3)
    fig.tight_layout()
    return fig


def _parse_size_to_mb(raw_value: str) -> float:
    value = raw_value.strip().lower().replace(" ", "")
    units = {
        "b": 1 / (1024 * 1024),
        "kib": 1 / 1024,
        "kb": 1 / 1024,
        "mib": 1,
        "mb": 1,
        "gib": 1024,
        "gb": 1024,
    }
    for unit, multiplier in units.items():
        if value.endswith(unit):
            number = float(value[: -len(unit)] or 0)
            return number * multiplier
    return float(value)


def _run_subprocess(command: list[str]) -> str:
    completed = subprocess.run(command, capture_output=True, text=True, check=True)
    return completed.stdout


def list_running_nids_containers() -> list[str]:
    output = _run_subprocess(["docker", "ps", "--format", "{{.Names}}"])
    return [line.strip() for line in output.splitlines() if line.strip().startswith("nids-")]


def collect_docker_stats(
    *,
    container_names: list[str] | None = None,
    samples: int = 3,
    interval_seconds: float = 2.0,
) -> pd.DataFrame:
    container_names = container_names or list_running_nids_containers()
    if not container_names:
        raise ValueError("No running nids-* containers found")

    rows: list[dict[str, Any]] = []
    for sample_idx in range(samples):
        output = _run_subprocess(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}", *container_names]
        )
        for line in output.splitlines():
            if not line.strip():
                continue
            raw = json.loads(line)
            mem_usage = str(raw.get("MemUsage", "0MiB / 0MiB")).split("/")[0].strip()
            rows.append(
                {
                    "sample": sample_idx + 1,
                    "container": raw.get("Name"),
                    "cpu_percent": float(str(raw.get("CPUPerc", "0")).replace("%", "").strip() or 0.0),
                    "mem_usage_mb": _parse_size_to_mb(mem_usage),
                }
            )
        if sample_idx < samples - 1:
            time.sleep(interval_seconds)

    frame = pd.DataFrame(rows)
    if frame.empty:
        raise ValueError("Docker stats command returned no data")

    summary = (
        frame.groupby("container", as_index=False)
        .agg(
            cpu_percent_avg=("cpu_percent", "mean"),
            cpu_percent_max=("cpu_percent", "max"),
            mem_usage_mb_avg=("mem_usage_mb", "mean"),
            mem_usage_mb_max=("mem_usage_mb", "max"),
        )
        .sort_values("container")
        .reset_index(drop=True)
    )
    return summary


def export_dataframe(frame: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(path, index=False, encoding="utf-8")


def export_figure(fig: plt.Figure, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, bbox_inches="tight", dpi=150)
