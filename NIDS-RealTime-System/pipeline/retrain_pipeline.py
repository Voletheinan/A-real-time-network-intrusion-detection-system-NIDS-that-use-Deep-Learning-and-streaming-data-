from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

import pandas as pd
from pymongo import MongoClient

from configs.feature_schema import FeatureSchema
from configs.settings import load_config
from ml.model.features import FEATURE_COLUMNS
from ml.training.train_cnn_lstm import train


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("pipeline.retrain")

APPROVED_LABEL_STATUSES = {"confirmed_human", "ground_truth"}
AUTO_ACCEPTED_LABEL_STATUSES = {"auto_accepted", "auto_signature"}


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _feature_columns(config_path: str | None = None) -> list[str]:
    cfg = load_config(config_path)
    model_cfg = cfg.section("model")
    schema_name = str(model_cfg.get("feature_schema", "full"))
    configured_columns = model_cfg.get("feature_columns")
    if isinstance(configured_columns, list) and configured_columns:
        return [str(col) for col in configured_columns]
    if schema_name in {"engineered", "full"}:
        return FeatureSchema.get_feature_list(schema_name)
    return FEATURE_COLUMNS.copy()


def _select_training_label(
    doc: Dict[str, Any],
    *,
    require_ground_truth: bool,
    min_auto_confidence: float,
) -> tuple[int, str, str, float] | None:
    try:
        doc_label = int(doc.get("label"))
    except (TypeError, ValueError):
        return None

    if doc_label not in {0, 1}:
        return None

    label_status = str(doc.get("label_status", "")).strip().lower()
    label_source = str(doc.get("label_source", "")).strip().lower()
    label_confidence = _to_float(doc.get("label_confidence"), 0.0)

    if label_status in APPROVED_LABEL_STATUSES:
        return (
            doc_label,
            label_source or "human_in_the_loop",
            label_status,
            max(label_confidence, 1.0),
        )

    if not require_ground_truth:
        if (
            label_status in AUTO_ACCEPTED_LABEL_STATUSES
            or label_source in {"model_inference", "auto_signature"}
        ):
            if doc_label == 0 or label_confidence >= min_auto_confidence:
                normalized_status = (
                    label_status if label_status in AUTO_ACCEPTED_LABEL_STATUSES else "auto_accepted"
                )
                return (
                    doc_label,
                    label_source or "model_inference",
                    normalized_status,
                    label_confidence,
                )

    return None


def _document_key(doc: Dict[str, Any], collection_name: str) -> str:
    idempotency_key = str(doc.get("idempotency_key", "")).strip()
    if idempotency_key:
        return idempotency_key

    flow_id = str(doc.get("flow_id", "")).strip()
    event_time = str(doc.get("event_time", "")).strip()
    if flow_id or event_time:
        return f"{flow_id}|{event_time}"

    return f"{collection_name}|{hash(json.dumps(doc, sort_keys=True, default=str))}"


def _label_priority(label_status: str) -> int:
    if label_status == "ground_truth":
        return 3
    if label_status == "confirmed_human":
        return 2
    if label_status in AUTO_ACCEPTED_LABEL_STATUSES:
        return 1
    return 0


def _normalize_training_row(
    doc: Dict[str, Any],
    *,
    feature_columns: list[str],
    require_ground_truth: bool,
    min_auto_confidence: float,
    collection_name: str,
) -> Dict[str, Any] | None:
    features = doc.get("features", {})
    if not isinstance(features, dict):
        return None

    selected_label = _select_training_label(
        doc,
        require_ground_truth=require_ground_truth,
        min_auto_confidence=min_auto_confidence,
    )
    if selected_label is None:
        return None

    label, label_source, label_status, label_confidence = selected_label
    row = {column: _to_float(features.get(column, 0.0), 0.0) for column in feature_columns}
    row["label"] = label
    row["label_source"] = label_source
    row["label_status"] = label_status
    row["label_confidence"] = label_confidence
    row["sample_key"] = _document_key(doc, collection_name)
    row["source_collection"] = collection_name
    row["label_priority"] = _label_priority(label_status)
    return row


def _load_labeled_samples_from_mongo(config_path: str | None = None) -> tuple[pd.DataFrame, Dict[str, Any]]:
    cfg = load_config(config_path)
    mongo_cfg = cfg.section("mongodb")
    train_cfg = cfg.section("training")
    labeling_cfg = cfg.section("labeling")
    feature_columns = _feature_columns(config_path=config_path)
    require_ground_truth = bool(train_cfg.get("require_ground_truth_for_retrain", True))
    min_auto_confidence = float(labeling_cfg.get("auto_signature_min_confidence", 0.8))
    min_attack_label_conf = float(
        labeling_cfg.get(
            "min_training_attack_label_confidence",
            labeling_cfg.get("min_training_label_confidence", 0.75),
        )
    )
    min_benign_label_conf = float(labeling_cfg.get("min_training_benign_label_confidence", 0.55))

    client = MongoClient(mongo_cfg.get("uri"))
    db = client[mongo_cfg.get("database")]
    collection_names = [
        str(mongo_cfg.get("predictions_collection", "predictions")),
        str(mongo_cfg.get("attacks_collection", "detected_attacks")),
    ]

    selected_rows: Dict[str, Dict[str, Any]] = {}
    stats: Dict[str, Any] = {
        "collections": {
            collection_name: {"total": 0, "accepted": 0, "duplicates": 0, "skipped": 0}
            for collection_name in collection_names
        },
        "require_ground_truth": require_ground_truth,
    }

    try:
        for collection_name in collection_names:
            collection = db[collection_name]
            for doc in collection.find({}, {"_id": 0}):
                stats["collections"][collection_name]["total"] += 1
                row = _normalize_training_row(
                    doc,
                    feature_columns=feature_columns,
                    require_ground_truth=require_ground_truth,
                    min_auto_confidence=min_auto_confidence,
                    collection_name=collection_name,
                )
                if row is None:
                    stats["collections"][collection_name]["skipped"] += 1
                    continue

                label_confidence = float(row["label_confidence"])
                if row["label"] == 1 and label_confidence < min_attack_label_conf:
                    stats["collections"][collection_name]["skipped"] += 1
                    continue
                if row["label"] == 0 and label_confidence < min_benign_label_conf:
                    stats["collections"][collection_name]["skipped"] += 1
                    continue

                key = str(row["sample_key"])
                existing = selected_rows.get(key)
                if existing is not None and int(existing["label_priority"]) > int(row["label_priority"]):
                    stats["collections"][collection_name]["duplicates"] += 1
                    continue

                if existing is not None:
                    previous_collection = str(existing["source_collection"])
                    stats["collections"][previous_collection]["duplicates"] += 1

                selected_rows[key] = row
                stats["collections"][collection_name]["accepted"] += 1
    finally:
        client.close()

    rows = list(selected_rows.values())
    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values(["label_priority", "sample_key"], ascending=[False, True]).drop_duplicates(
            subset=["sample_key"],
            keep="first",
        )
        label_stats = (
            df.groupby(["label", "label_source", "label_status"])
            .size()
            .reset_index(name="count")
            .to_dict("records")
        )
    else:
        label_stats = []

    stats["selected_rows"] = int(len(df.index))
    stats["label_distribution"] = label_stats
    logger.info("Mongo retrain dataset stats: %s", stats)
    return df, stats


def _prepare_training_set(config_path: str | None = None) -> tuple[Path, Dict[str, Any]]:
    feature_columns = _feature_columns(config_path=config_path)
    train_df, dataset_stats = _load_labeled_samples_from_mongo(config_path=config_path)

    if train_df.empty:
        raise ValueError("No labeled Mongo samples available for retraining")

    class_counts = train_df["label"].value_counts().sort_index().to_dict()
    if len(class_counts) < 2:
        raise ValueError(
            f"Retrain dataset requires at least 2 labeled classes, found {class_counts}"
        )

    training_df = train_df.drop(columns=["sample_key", "source_collection", "label_priority"], errors="ignore")

    output = Path("./pipeline/artifacts")
    output.mkdir(parents=True, exist_ok=True)
    output_file = output / f"retrain_dataset_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.parquet"
    training_df.to_parquet(output_file, index=False)

    dataset_stats["feature_columns"] = feature_columns
    dataset_stats["class_counts"] = {str(label): int(count) for label, count in class_counts.items()}
    dataset_stats["training_rows"] = int(len(training_df.index))
    return output_file, dataset_stats


def run(config_path: str | None = None) -> Dict[str, object]:
    training_data, dataset_stats = _prepare_training_set(config_path=config_path)
    result = train(
        data_path=str(training_data),
        config_path=config_path,
        dataset_metadata=dataset_stats,
    )
    logger.info("Retrain pipeline result: %s", result)
    return {"training_data": str(training_data), "dataset": dataset_stats, **result}


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Spark-based NIDS retraining pipeline")
    parser.add_argument("--config", default=None)
    args = parser.parse_args()

    run(config_path=args.config)


if __name__ == "__main__":
    main()
