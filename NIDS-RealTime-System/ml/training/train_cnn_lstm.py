from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any, Tuple

import joblib
import mlflow
import mlflow.tensorflow
import numpy as np
import pandas as pd
from sklearn.metrics import f1_score
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler

from configs.feature_schema import FeatureSchema
from configs.settings import load_config
from ml.model.cnn_lstm import build_cnn_lstm
from ml.model.features import FEATURE_COLUMNS


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ml.train")


def _load_dataset(path: Path) -> pd.DataFrame:
    if path.suffix.lower() == ".parquet":
        return pd.read_parquet(path)
    return pd.read_csv(path)


def _feature_columns(config_path: str | None = None) -> list[str]:
    config = load_config(config_path)
    model_cfg = config.section("model")
    schema_name = str(model_cfg.get("feature_schema", "full"))
    configured_columns = model_cfg.get("feature_columns")
    if isinstance(configured_columns, list) and configured_columns:
        return [str(col) for col in configured_columns]
    if schema_name in {"engineered", "full"}:
        return FeatureSchema.get_feature_list(schema_name)
    return FEATURE_COLUMNS.copy()


def _prepare_xy(df: pd.DataFrame, feature_columns: list[str]) -> Tuple[np.ndarray, np.ndarray]:
    missing = [column for column in feature_columns if column not in df.columns]
    if missing:
        raise ValueError(f"Training dataset missing required feature columns: {missing}")

    x = df[feature_columns].fillna(0.0).to_numpy(dtype=np.float32)
    y = df["label"].astype(int).to_numpy()
    return x, y


def _promote_if_better(
    metric_f1: float,
    model_path: Path,
    scaler_path: Path,
    metadata: Dict[str, Any],
    config_path: str | None,
) -> bool:
    config = load_config(config_path)
    model_cfg = config.section("model")

    active_metadata = Path(model_cfg.get("active_metadata_path", "./ml/model_store/active_metadata.json"))
    active_model = Path(model_cfg.get("active_model_path", "./ml/model_store/active_model.keras"))
    active_scaler = Path(model_cfg.get("active_scaler_path", "./ml/model_store/active_scaler.joblib"))

    previous_f1 = -1.0
    if active_metadata.exists():
        try:
            active_metadata_payload = json.loads(active_metadata.read_text(encoding="utf-8"))
            metrics = active_metadata_payload.get("metrics", {})
            previous_f1 = float(metrics.get("f1_macro", active_metadata_payload.get("f1_macro", -1.0)))
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            logger.warning("Active metadata is missing or invalid, treating current f1 as unknown")
            previous_f1 = -1.0

    if metric_f1 <= previous_f1:
        logger.info("Candidate model f1=%.4f is not better than current f1=%.4f", metric_f1, previous_f1)
        return False

    active_model.parent.mkdir(parents=True, exist_ok=True)
    active_scaler.parent.mkdir(parents=True, exist_ok=True)

    model_path.replace(active_model)
    scaler_path.replace(active_scaler)

    active_metadata.parent.mkdir(parents=True, exist_ok=True)
    active_metadata.write_text(
        json.dumps(
            {
                **metadata,
                "promoted": True,
                "promoted_at": datetime.utcnow().isoformat(),
                "previous_active_f1_macro": previous_f1,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    logger.info("Promoted new active model with f1=%.4f", metric_f1)
    return True


def _serialize_shape(value: Any) -> list[int | None] | None:
    if isinstance(value, (list, tuple)):
        return [int(dim) if isinstance(dim, (int, np.integer)) else None for dim in value]
    return None


def _label_names(classes: list[int]) -> list[str]:
    if classes == [0, 1]:
        return ["normal", "attack"]
    return [f"class_{class_id}" for class_id in classes]


def _build_training_metadata(
    *,
    run_name: str,
    data_path: str,
    config_path: str | None,
    feature_columns: list[str],
    classes: list[int],
    class_counts: dict[str, int],
    scaler: StandardScaler,
    model,
    f1_macro: float,
    final_train_loss: float,
    final_val_loss: float,
    dataset_metadata: dict[str, Any] | None,
) -> dict[str, Any]:
    config = load_config(config_path)
    train_cfg = config.section("training")
    model_cfg = config.section("model")
    schema_name = str(model_cfg.get("feature_schema", "full"))
    benign_class_ids = [0] if 0 in classes else []

    metadata: dict[str, Any] = {
        "run_name": run_name,
        "trained_at": datetime.utcnow().isoformat(),
        "training_data_path": data_path,
        "num_features": len(feature_columns),
        "num_classes": len(classes),
        "feature_cols": feature_columns,
        "label_names": _label_names(classes),
        "metrics": {
            "f1_macro": float(f1_macro),
            "final_train_loss": float(final_train_loss),
            "final_val_loss": float(final_val_loss),
        },
        "training": {
            "epochs": int(train_cfg.get("epochs", 8)),
            "batch_size": int(train_cfg.get("batch_size", 128)),
            "validation_split": float(train_cfg.get("validation_split", 0.2)),
            "random_seed": int(train_cfg.get("random_seed", 42)),
        },
        "model": {
            "name": getattr(model, "name", "nids_cnn_lstm"),
            "feature_schema": schema_name,
            "feature_schema_version": str(model_cfg.get("feature_schema_version", FeatureSchema.SCHEMA_VERSION)),
            "feature_columns": feature_columns,
            "expected_num_features": len(feature_columns),
            "input_shape": _serialize_shape(getattr(model, "input_shape", None)),
            "output_shape": _serialize_shape(getattr(model, "output_shape", None)),
            "num_classes": len(classes),
        },
        "scaler": {
            "type": scaler.__class__.__name__,
            "n_features_in": int(getattr(scaler, "n_features_in_", len(feature_columns))),
            "mean": [float(value) for value in getattr(scaler, "mean_", [])],
            "scale": [float(value) for value in getattr(scaler, "scale_", [])],
            "var": [float(value) for value in getattr(scaler, "var_", [])],
        },
        "labels": {
            "class_ids": classes,
            "label_names": _label_names(classes),
            "benign_class_ids": benign_class_ids,
            "class_counts": class_counts,
        },
    }

    if dataset_metadata is not None:
        metadata["dataset"] = dataset_metadata

    return metadata


def train(data_path: str, config_path: str | None = None, dataset_metadata: dict[str, Any] | None = None) -> dict:
    config = load_config(config_path)
    train_cfg = config.section("training")
    mlflow_cfg = config.section("mlflow")
    model_cfg = config.section("model")
    feature_columns = _feature_columns(config_path=config_path)

    df = _load_dataset(Path(data_path))
    x, y = _prepare_xy(df, feature_columns=feature_columns)
    classes = sorted(int(class_id) for class_id in np.unique(y).tolist())
    if len(classes) < 2:
        raise ValueError(f"Training requires at least 2 classes, found {classes}")
    if classes != list(range(len(classes))):
        raise ValueError(
            f"Training labels must be contiguous zero-based integers, found {classes}"
        )

    class_counts = {
        str(int(class_id)): int((y == class_id).sum())
        for class_id in classes
    }

    x_train, x_val, y_train, y_val = train_test_split(
        x,
        y,
        test_size=float(train_cfg.get("validation_split", 0.2)),
        random_state=int(train_cfg.get("random_seed", 42)),
        stratify=y,
    )

    scaler = StandardScaler()
    x_train = scaler.fit_transform(x_train)
    x_val = scaler.transform(x_val)

    x_train = x_train.reshape((x_train.shape[0], 1, x_train.shape[1]))
    x_val = x_val.reshape((x_val.shape[0], 1, x_val.shape[1]))

    model = build_cnn_lstm(num_features=x_train.shape[2], num_classes=int(np.unique(y).size))

    mlflow.set_tracking_uri(mlflow_cfg.get("tracking_uri", "http://localhost:5000"))
    mlflow.set_experiment(mlflow_cfg.get("experiment_name", "nids-continuous-learning"))

    candidate_dir = Path(model_cfg.get("candidate_dir", "./ml/model_store/candidates"))
    candidate_dir.mkdir(parents=True, exist_ok=True)

    run_name = f"retrain-{datetime.utcnow().strftime('%Y%m%d-%H%M%S')}"
    candidate_model_path = candidate_dir / f"{run_name}.keras"
    candidate_scaler_path = candidate_dir / f"{run_name}.joblib"
    candidate_metadata_path = candidate_dir / f"{run_name}.json"

    with mlflow.start_run(run_name=run_name):
        history = model.fit(
            x_train,
            y_train,
            validation_data=(x_val, y_val),
            epochs=int(train_cfg.get("epochs", 8)),
            batch_size=int(train_cfg.get("batch_size", 128)),
            verbose=1,
        )

        y_prob = model.predict(x_val, verbose=0)
        y_pred = np.argmax(y_prob, axis=1)
        f1_macro = float(f1_score(y_val, y_pred, average="macro"))

        model.save(candidate_model_path)
        joblib.dump(scaler, candidate_scaler_path)

        mlflow.log_param("feature_schema", str(model_cfg.get("feature_schema", "full")))
        mlflow.log_param("num_features", x_train.shape[2])
        mlflow.log_param("num_classes", int(np.unique(y).size))
        mlflow.log_metric("val_f1_macro", f1_macro)
        mlflow.tensorflow.log_model(model=model, artifact_path="model")

        try:
            mlflow.register_model(
                model_uri=f"runs:/{mlflow.active_run().info.run_id}/model",
                name=mlflow_cfg.get("registered_model_name", "nids-cnn-lstm"),
            )
        except Exception as exc:
            logger.warning("Model registry step skipped: %s", exc)

        metadata = _build_training_metadata(
            run_name=run_name,
            data_path=data_path,
            config_path=config_path,
            feature_columns=feature_columns,
            classes=classes,
            class_counts=class_counts,
            scaler=scaler,
            model=model,
            f1_macro=f1_macro,
            final_train_loss=float(history.history["loss"][-1]),
            final_val_loss=float(history.history["val_loss"][-1]),
            dataset_metadata=dataset_metadata,
        )

        promoted = _promote_if_better(
            metric_f1=f1_macro,
            model_path=candidate_model_path,
            scaler_path=candidate_scaler_path,
            metadata=metadata,
            config_path=config_path,
        )

        candidate_metadata = {
            **metadata,
            "promoted": promoted,
            "promotion_checked_at": datetime.utcnow().isoformat(),
        }
        candidate_metadata_path.write_text(
            json.dumps(candidate_metadata, indent=2),
            encoding="utf-8",
        )
        try:
            mlflow.log_dict(candidate_metadata, "training_metadata.json")
        except Exception as exc:
            logger.warning("Failed to log training metadata to MLflow: %s", exc)

        result = {
            "run_name": run_name,
            "f1_macro": f1_macro,
            "promoted": promoted,
            "final_train_loss": float(history.history["loss"][-1]),
            "final_val_loss": float(history.history["val_loss"][-1]),
            "candidate_model_path": str(candidate_model_path),
            "candidate_scaler_path": str(candidate_scaler_path),
            "candidate_metadata_path": str(candidate_metadata_path),
        }

        logger.info("Training done: %s", result)
        return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Train or retrain CNN-LSTM for NIDS")
    parser.add_argument("--data", required=True, help="Path to training dataset parquet/csv")
    parser.add_argument("--config", default=None, help="Path to system config")
    args = parser.parse_args()

    train(data_path=args.data, config_path=args.config)


if __name__ == "__main__":
    main()
