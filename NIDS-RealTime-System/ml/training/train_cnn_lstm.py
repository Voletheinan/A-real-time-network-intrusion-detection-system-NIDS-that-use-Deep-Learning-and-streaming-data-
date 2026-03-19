from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Tuple

import joblib
import mlflow
import mlflow.tensorflow
import numpy as np
import pandas as pd
from sklearn.metrics import f1_score
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler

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


def _prepare_xy(df: pd.DataFrame) -> Tuple[np.ndarray, np.ndarray]:
    x = df[FEATURE_COLUMNS].fillna(0.0).to_numpy(dtype=np.float32)
    y = df["label"].astype(int).to_numpy()
    return x, y


def _promote_if_better(
    metric_f1: float,
    model_path: Path,
    scaler_path: Path,
    config_path: str | None,
) -> bool:
    config = load_config(config_path)
    model_cfg = config.section("model")

    active_metadata = Path(model_cfg.get("active_metadata_path", "./ml/model_store/active_metadata.json"))
    active_model = Path(model_cfg.get("active_model_path", "./ml/model_store/active_model.keras"))
    active_scaler = Path(model_cfg.get("active_scaler_path", "./ml/model_store/active_scaler.joblib"))

    previous_f1 = -1.0
    if active_metadata.exists():
        previous_f1 = float(json.loads(active_metadata.read_text(encoding="utf-8")).get("f1_macro", -1.0))

    if metric_f1 <= previous_f1:
        logger.info("Candidate model f1=%.4f is not better than current f1=%.4f", metric_f1, previous_f1)
        return False

    active_model.parent.mkdir(parents=True, exist_ok=True)
    active_scaler.parent.mkdir(parents=True, exist_ok=True)

    model_path.replace(active_model)
    scaler_path.replace(active_scaler)

    active_metadata.write_text(
        json.dumps(
            {
                "f1_macro": metric_f1,
                "updated_at": datetime.utcnow().isoformat(),
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    logger.info("Promoted new active model with f1=%.4f", metric_f1)
    return True


def train(data_path: str, config_path: str | None = None) -> dict:
    config = load_config(config_path)
    train_cfg = config.section("training")
    mlflow_cfg = config.section("mlflow")
    model_cfg = config.section("model")

    df = _load_dataset(Path(data_path))
    x, y = _prepare_xy(df)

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

        promoted = _promote_if_better(
            metric_f1=f1_macro,
            model_path=candidate_model_path,
            scaler_path=candidate_scaler_path,
            config_path=config_path,
        )

        result = {
            "run_name": run_name,
            "f1_macro": f1_macro,
            "promoted": promoted,
            "final_train_loss": float(history.history["loss"][-1]),
            "final_val_loss": float(history.history["val_loss"][-1]),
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
