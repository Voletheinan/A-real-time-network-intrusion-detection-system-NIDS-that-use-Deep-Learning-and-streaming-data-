from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

os.environ.setdefault("TF_CPP_MIN_LOG_LEVEL", "2")

import joblib
import numpy as np
import pandas as pd
import tensorflow as tf
from sklearn.metrics import (
    accuracy_score,
    classification_report,
    confusion_matrix,
    precision_recall_fscore_support,
)

from configs.settings import load_config
from ml.model.features import FEATURE_COLUMNS


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ml.evaluate")
tf.get_logger().setLevel("ERROR")


def _load_json(path: Path | None) -> dict[str, Any] | None:
    if path is None or not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _auto_metadata_path(model_path: Path) -> Path | None:
    candidates = [
        model_path.with_suffix(".json"),
        model_path.parent / "model_metadata.json",
        model_path.parent / "active_metadata.json",
    ]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return None


def _load_feature_list(path: Path) -> list[str]:
    return [line.strip() for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _resolve_feature_columns(
    *,
    metadata: dict[str, Any] | None,
    feature_list_path: Path | None,
    config_path: str | None,
) -> tuple[list[str], str]:
    if feature_list_path is not None:
        return _load_feature_list(feature_list_path), f"feature_list:{feature_list_path}"

    if metadata is not None:
        metadata_model = metadata.get("model", {})
        metadata_columns = metadata_model.get("feature_columns", metadata.get("feature_cols", []))
        if isinstance(metadata_columns, list) and metadata_columns:
            return [str(col) for col in metadata_columns], "metadata"

    if config_path:
        config = load_config(config_path)
        configured_columns = config.section("model").get("feature_columns")
        if isinstance(configured_columns, list) and configured_columns:
            return [str(col) for col in configured_columns], f"config:{config_path}"

    return FEATURE_COLUMNS.copy(), "default:ml.model.features"


def _resolve_label_names(
    *,
    metadata: dict[str, Any] | None,
    label_mapping_path: Path | None,
    classes: list[int],
) -> tuple[list[str], str]:
    if label_mapping_path is not None:
        mapping_df = pd.read_csv(label_mapping_path)
        if {"encoded_label", "original_label"}.issubset(mapping_df.columns):
            label_lookup = {
                int(row["encoded_label"]): str(row["original_label"])
                for _, row in mapping_df.iterrows()
            }
            return [label_lookup.get(class_id, f"class_{class_id}") for class_id in classes], f"label_mapping:{label_mapping_path}"

    if metadata is not None:
        metadata_labels = metadata.get("labels", {})
        label_names = metadata_labels.get("label_names", metadata.get("label_names", []))
        if isinstance(label_names, list) and label_names:
            if len(label_names) >= len(classes):
                return [str(label_names[class_id]) if class_id < len(label_names) else f"class_{class_id}" for class_id in classes], "metadata"
            return [str(name) for name in label_names], "metadata"

    return [f"class_{class_id}" for class_id in classes], "generated"


def _load_dataset(path: Path, feature_columns: list[str]) -> tuple[pd.DataFrame, np.ndarray, np.ndarray]:
    required_columns = list(dict.fromkeys([*feature_columns, "label"]))
    if path.suffix.lower() == ".parquet":
        frame = pd.read_parquet(path, columns=required_columns)
    else:
        frame = pd.read_csv(path, usecols=required_columns)

    missing = [column for column in required_columns if column not in frame.columns]
    if missing:
        raise ValueError(f"Dataset missing required columns: {missing}")

    x = frame[feature_columns].astype(np.float32).to_numpy()
    y = frame["label"].astype(np.int32).to_numpy()
    return frame, x, y


def _prepare_tensor(model: tf.keras.Model, x: np.ndarray) -> np.ndarray:
    input_shape = getattr(model, "input_shape", None)
    if isinstance(input_shape, list):
        input_shape = input_shape[0]

    if isinstance(input_shape, tuple) and len(input_shape) == 3:
        expected_dim1 = input_shape[1]
        expected_dim2 = input_shape[2]
        n_features = x.shape[1]

        if expected_dim1 == n_features and expected_dim2 == 1:
            return x.reshape((x.shape[0], n_features, 1))
        if expected_dim1 == 1 and expected_dim2 == n_features:
            return x.reshape((x.shape[0], 1, n_features))

        raise ValueError(
            f"Unsupported model input shape {input_shape} for feature width {n_features}"
        )

    if isinstance(input_shape, tuple) and len(input_shape) == 2:
        expected_width = input_shape[1]
        if expected_width not in {None, x.shape[1]}:
            raise ValueError(
                f"Model expects width {expected_width}, but dataset has {x.shape[1]} features"
            )
        return x

    raise ValueError(f"Unsupported model input shape: {input_shape}")


def _maybe_plot_confusion_matrix(
    output_path: Path,
    matrix: np.ndarray,
    label_names: list[str],
) -> str | None:
    try:
        import matplotlib.pyplot as plt
    except Exception:
        logger.warning("matplotlib is unavailable, skipping confusion matrix image")
        return None

    fig, ax = plt.subplots(figsize=(8, 6))
    im = ax.imshow(matrix, interpolation="nearest", cmap=plt.cm.Blues)
    ax.set_title("Confusion Matrix")
    plt.colorbar(im, ax=ax)
    ax.set_xticks(range(len(label_names)))
    ax.set_yticks(range(len(label_names)))
    ax.set_xticklabels(label_names, rotation=45, ha="right")
    ax.set_yticklabels(label_names)
    ax.set_ylabel("True Label")
    ax.set_xlabel("Predicted Label")

    threshold = matrix.max() / 2 if matrix.size else 0
    for row_idx in range(matrix.shape[0]):
        for col_idx in range(matrix.shape[1]):
            ax.text(
                col_idx,
                row_idx,
                format(int(matrix[row_idx, col_idx]), "d"),
                ha="center",
                va="center",
                color="white" if matrix[row_idx, col_idx] > threshold else "black",
            )

    plt.tight_layout()
    fig.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return str(output_path)


def evaluate(
    *,
    model_path: Path,
    data_path: Path,
    output_dir: Path,
    config_path: str | None = None,
    metadata_path: Path | None = None,
    feature_list_path: Path | None = None,
    label_mapping_path: Path | None = None,
    scaler_path: Path | None = None,
    apply_scaler: bool = False,
    batch_size: int = 256,
) -> dict[str, Any]:
    metadata = _load_json(metadata_path)
    feature_columns, feature_source = _resolve_feature_columns(
        metadata=metadata,
        feature_list_path=feature_list_path,
        config_path=config_path,
    )
    frame, x, y_true = _load_dataset(data_path, feature_columns=feature_columns)

    if apply_scaler:
        if scaler_path is None:
            raise ValueError("--apply-scaler requires --scaler")
        scaler = joblib.load(scaler_path)
        x = scaler.transform(x)

    model = tf.keras.models.load_model(model_path)
    tensor = _prepare_tensor(model, x)

    probabilities = model.predict(tensor, batch_size=batch_size, verbose=0)
    if probabilities.ndim == 1 or (probabilities.ndim == 2 and probabilities.shape[1] == 1):
        flat_probs = probabilities.reshape(-1)
        y_pred = (flat_probs >= 0.5).astype(np.int32)
    else:
        y_pred = np.argmax(probabilities, axis=1).astype(np.int32)

    classes = sorted(int(class_id) for class_id in np.unique(np.concatenate([y_true, y_pred])).tolist())
    label_names, label_source = _resolve_label_names(
        metadata=metadata,
        label_mapping_path=label_mapping_path,
        classes=classes,
    )

    compiled_metrics: dict[str, float] | None = None
    try:
        raw_metrics = model.evaluate(tensor, y_true, batch_size=batch_size, verbose=0, return_dict=True)
        compiled_metrics = {str(key): float(value) for key, value in raw_metrics.items()}
    except Exception as exc:
        logger.warning("Skipping compiled metric evaluation: %s", exc)

    accuracy = float(accuracy_score(y_true, y_pred))
    precision_macro, recall_macro, f1_macro, _ = precision_recall_fscore_support(
        y_true,
        y_pred,
        labels=classes,
        average="macro",
        zero_division=0,
    )
    precision_weighted, recall_weighted, f1_weighted, _ = precision_recall_fscore_support(
        y_true,
        y_pred,
        labels=classes,
        average="weighted",
        zero_division=0,
    )
    matrix = confusion_matrix(y_true, y_pred, labels=classes)
    matrix_normalized = confusion_matrix(y_true, y_pred, labels=classes, normalize="true")
    report_dict = classification_report(
        y_true,
        y_pred,
        labels=classes,
        target_names=label_names,
        digits=4,
        zero_division=0,
        output_dict=True,
    )
    report_text = classification_report(
        y_true,
        y_pred,
        labels=classes,
        target_names=label_names,
        digits=4,
        zero_division=0,
    )

    class_distribution = {
        str(class_id): int((y_true == class_id).sum())
        for class_id in classes
    }
    per_class_summary = []
    for row_idx, class_id in enumerate(classes):
        support = int(class_distribution[str(class_id)])
        correct = int(matrix[row_idx, row_idx]) if row_idx < matrix.shape[0] else 0
        per_class_summary.append(
            {
                "class_id": class_id,
                "label_name": label_names[row_idx] if row_idx < len(label_names) else f"class_{class_id}",
                "support": support,
                "correct": correct,
                "recall": float(matrix_normalized[row_idx, row_idx]) if support else 0.0,
            }
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    run_name = f"{model_path.stem}-{data_path.stem}-{datetime.now(UTC).strftime('%Y%m%d-%H%M%S')}"
    matrix_path = output_dir / f"{run_name}-confusion_matrix.csv"
    matrix_norm_path = output_dir / f"{run_name}-confusion_matrix_normalized.csv"
    report_path = output_dir / f"{run_name}-metrics.json"
    image_path = output_dir / f"{run_name}-confusion_matrix.png"

    pd.DataFrame(matrix, index=label_names, columns=label_names).to_csv(matrix_path, encoding="utf-8")
    pd.DataFrame(matrix_normalized, index=label_names, columns=label_names).to_csv(matrix_norm_path, encoding="utf-8")
    confusion_matrix_image = _maybe_plot_confusion_matrix(image_path, matrix, label_names)

    result = {
        "model_path": str(model_path),
        "data_path": str(data_path),
        "metadata_path": str(metadata_path) if metadata_path else None,
        "feature_columns_source": feature_source,
        "feature_columns": feature_columns,
        "label_names_source": label_source,
        "label_names": label_names,
        "samples": int(frame.shape[0]),
        "num_features": int(len(feature_columns)),
        "class_distribution": class_distribution,
        "apply_scaler": apply_scaler,
        "scaler_path": str(scaler_path) if scaler_path else None,
        "model_input_shape": list(model.input_shape) if not isinstance(model.input_shape, list) else [list(shape) for shape in model.input_shape],
        "compiled_metrics": compiled_metrics,
        "metrics": {
            "accuracy": accuracy,
            "precision_macro": float(precision_macro),
            "recall_macro": float(recall_macro),
            "f1_macro": float(f1_macro),
            "precision_weighted": float(precision_weighted),
            "recall_weighted": float(recall_weighted),
            "f1_weighted": float(f1_weighted),
        },
        "classification_report": report_dict,
        "classification_report_text": report_text,
        "confusion_matrix": matrix.tolist(),
        "confusion_matrix_normalized": matrix_normalized.tolist(),
        "per_class_summary": per_class_summary,
        "artifacts": {
            "metrics_json": str(report_path),
            "confusion_matrix_csv": str(matrix_path),
            "confusion_matrix_normalized_csv": str(matrix_norm_path),
            "confusion_matrix_image": confusion_matrix_image,
        },
    }

    report_path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate a saved CNN-LSTM model on a labeled dataset")
    parser.add_argument("--model", required=True, help="Path to .keras model file")
    parser.add_argument("--data", required=True, help="Path to labeled parquet/csv dataset")
    parser.add_argument("--config", default=None, help="Optional system config path")
    parser.add_argument("--metadata", default=None, help="Optional metadata JSON path")
    parser.add_argument("--feature-list", default=None, help="Optional feature list text file")
    parser.add_argument("--label-mapping", default=None, help="Optional label mapping CSV")
    parser.add_argument("--scaler", default=None, help="Optional scaler joblib path")
    parser.add_argument("--apply-scaler", action="store_true", help="Transform dataset features with scaler before inference")
    parser.add_argument("--batch-size", type=int, default=256, help="Prediction batch size")
    parser.add_argument(
        "--output-dir",
        default="./ml/evaluation_reports",
        help="Directory for metrics and confusion matrix artifacts",
    )
    args = parser.parse_args()

    model_path = Path(args.model)
    data_path = Path(args.data)
    metadata_path = Path(args.metadata) if args.metadata else _auto_metadata_path(model_path)
    feature_list_path = Path(args.feature_list) if args.feature_list else None
    label_mapping_path = Path(args.label_mapping) if args.label_mapping else None
    scaler_path = Path(args.scaler) if args.scaler else None

    result = evaluate(
        model_path=model_path,
        data_path=data_path,
        output_dir=Path(args.output_dir),
        config_path=args.config,
        metadata_path=metadata_path,
        feature_list_path=feature_list_path,
        label_mapping_path=label_mapping_path,
        scaler_path=scaler_path,
        apply_scaler=bool(args.apply_scaler),
        batch_size=args.batch_size,
    )

    print(f"Model: {result['model_path']}")
    print(f"Data: {result['data_path']}")
    print(f"Metadata: {result['metadata_path']}")
    print(f"Feature columns source: {result['feature_columns_source']}")
    print(f"Label names source: {result['label_names_source']}")
    print(f"Samples: {result['samples']:,}")
    print(f"Accuracy: {result['metrics']['accuracy']:.4f}")
    print(f"Macro F1: {result['metrics']['f1_macro']:.4f}")
    print(f"Weighted F1: {result['metrics']['f1_weighted']:.4f}")
    if result["compiled_metrics"]:
        for key, value in result["compiled_metrics"].items():
            print(f"{key}: {value:.4f}")
    print()
    print("--- Classification Report ---")
    print(result["classification_report_text"])
    print("--- Confusion Matrix ---")
    print(np.array(result["confusion_matrix"]))
    print()
    print(f"Saved metrics to: {result['artifacts']['metrics_json']}")
    print(f"Saved confusion matrix CSV to: {result['artifacts']['confusion_matrix_csv']}")
    print(f"Saved normalized confusion matrix CSV to: {result['artifacts']['confusion_matrix_normalized_csv']}")
    if result["artifacts"]["confusion_matrix_image"]:
        print(f"Saved confusion matrix image to: {result['artifacts']['confusion_matrix_image']}")


if __name__ == "__main__":
    main()
