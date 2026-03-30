from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

import pandas as pd
from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when

from configs.settings import load_config
from ml.training.train_cnn_lstm import train
from ml.model.features import FEATURE_COLUMNS


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("pipeline.retrain")


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _signature_attack_confidence(features: Dict[str, Any], config_path: str | None = None) -> tuple[bool, float]:
    """Return (is_attack_by_signature, confidence) for lightweight automatic labeling."""
    cfg = load_config(config_path)
    labeling_cfg = cfg.section("labeling")

    suspicious_ports = {int(p) for p in labeling_cfg.get("suspicious_ports", [22, 23, 445, 3389])}
    bytes_in_threshold = float(labeling_cfg.get("attack_bytes_in_threshold", 100000.0))
    packets_in_threshold = float(labeling_cfg.get("attack_packets_in_threshold", 1000.0))
    entropy_threshold = float(labeling_cfg.get("attack_entropy_low_threshold", 2.0))

    dest_port = int(_to_float(features.get("dest_port", -1), -1))
    bytes_in = _to_float(features.get("bytes_in"), 0.0)
    num_pkts_in = _to_float(features.get("num_pkts_in"), 0.0)
    entropy = _to_float(features.get("entropy"), 10.0)

    suspicious_port_rule = dest_port in suspicious_ports
    volumetric_rule = (bytes_in >= bytes_in_threshold) or (num_pkts_in >= packets_in_threshold)
    low_entropy_rule = entropy <= entropy_threshold

    is_attack = (suspicious_port_rule and volumetric_rule) or (volumetric_rule and low_entropy_rule)
    rule_score = sum([suspicious_port_rule, volumetric_rule, low_entropy_rule]) / 3.0

    if is_attack:
        # Keep auto labels conservative by requiring strong rule match confidence downstream.
        confidence = min(0.75 + 0.25 * rule_score, 0.99)
    else:
        confidence = max(0.20, 0.60 * (1.0 - rule_score))
    return is_attack, confidence


def _load_attack_samples_from_mongo(uri: str, database: str, collection: str, config_path: str | None = None) -> pd.DataFrame:
    client = MongoClient(uri)
    docs = list(client[database][collection].find({}, {"_id": 0}))
    if not docs:
        return pd.DataFrame()

    cfg = load_config(config_path)
    labeling_cfg = cfg.section("labeling")
    require_human_confirmation = bool(labeling_cfg.get("require_human_confirmation_for_attacks", True))
    enable_auto_signature = bool(labeling_cfg.get("enable_auto_signature_labeling", True))
    auto_signature_min_conf = float(labeling_cfg.get("auto_signature_min_confidence", 0.8))

    rows = []
    accepted_human = 0
    accepted_auto = 0
    skipped = 0

    for doc in docs:
        features = doc.get("features", {})
        if not isinstance(features, dict):
            skipped += 1
            continue

        doc_label = doc.get("label")
        label_status = str(doc.get("label_status", "")).strip().lower()
        label_source = str(doc.get("label_source", "model_inference")).strip().lower()
        label_confidence = _to_float(doc.get("label_confidence"), 0.0)

        selected_label: int | None = None
        selected_source: str = ""
        selected_status: str = ""
        selected_confidence: float = 0.0

        # 1) Human-confirmed ground truth always wins.
        if doc_label in {0, 1} and label_status in {"confirmed_human", "ground_truth"}:
            selected_label = int(doc_label)
            selected_source = label_source or "human_in_the_loop"
            selected_status = label_status
            selected_confidence = max(label_confidence, 0.99)
            accepted_human += 1
        # 2) Optional automatic labeling from signatures for unlabeled or pending docs.
        elif enable_auto_signature:
            auto_attack, auto_confidence = _signature_attack_confidence(features, config_path=config_path)
            if auto_attack and auto_confidence >= auto_signature_min_conf:
                selected_label = 1
                selected_source = "auto_signature"
                selected_status = "auto_signature"
                selected_confidence = auto_confidence
                accepted_auto += 1

        if selected_label is None:
            skipped += 1
            continue

        if require_human_confirmation and selected_status not in {"confirmed_human", "ground_truth"}:
            skipped += 1
            continue

        row = {k: _to_float(features.get(k, 0.0), 0.0) for k in FEATURE_COLUMNS}
        row["label"] = selected_label
        row["label_source"] = selected_source
        row["label_status"] = selected_status
        row["label_confidence"] = selected_confidence
        rows.append(row)

    logger.info(
        "Mongo attack samples | total=%d | accepted_human=%d | accepted_auto=%d | skipped=%d",
        len(docs),
        accepted_human,
        accepted_auto,
        skipped,
    )
    return pd.DataFrame(rows)


def _auto_label_from_rules(raw_df, config_path: str | None = None):
    """Apply lightweight rule-based labeling when ground-truth label is absent.

    This is not a replacement for SOC analyst verification, but gives the retrain
    pipeline a minimum quality gate instead of treating all unseen traffic as benign.
    """
    cfg = load_config(config_path)
    labeling_cfg = cfg.section("labeling")

    suspicious_ports = labeling_cfg.get("suspicious_ports", [22, 23, 445, 3389])
    bytes_in_threshold = float(labeling_cfg.get("attack_bytes_in_threshold", 100000.0))
    packets_in_threshold = float(labeling_cfg.get("attack_packets_in_threshold", 1000.0))
    entropy_threshold = float(labeling_cfg.get("attack_entropy_low_threshold", 2.0))

    has_bytes_in = "bytes_in" in raw_df.columns
    has_num_pkts_in = "num_pkts_in" in raw_df.columns
    has_dest_port = "dest_port" in raw_df.columns
    has_entropy = "entropy" in raw_df.columns

    bytes_in_col = col("bytes_in").cast("double") if has_bytes_in else lit(0.0)
    num_pkts_in_col = col("num_pkts_in").cast("double") if has_num_pkts_in else lit(0.0)
    entropy_col = col("entropy").cast("double") if has_entropy else lit(10.0)
    port_col = col("dest_port").cast("int") if has_dest_port else lit(-1)

    suspicious_port_rule = port_col.isin([int(p) for p in suspicious_ports])
    volumetric_rule = (bytes_in_col >= lit(bytes_in_threshold)) | (num_pkts_in_col >= lit(packets_in_threshold))
    low_entropy_rule = entropy_col <= lit(entropy_threshold)

    attack_rule = (suspicious_port_rule & volumetric_rule) | (volumetric_rule & low_entropy_rule)

    return (
        raw_df
        .withColumn("label", when(attack_rule, lit(1)).otherwise(lit(0)))
        .withColumn("label_source", lit("auto_rule_labeling"))
        .withColumn("label_status", lit("auto_signature"))
        .withColumn("label_confidence", when(attack_rule, lit(0.85)).otherwise(lit(0.60)))
    )


def _prepare_training_set(config_path: str | None = None) -> Path:
    cfg = load_config(config_path)
    spark_cfg = cfg.section("spark")
    lake_cfg = cfg.section("data_lake")
    mongo_cfg = cfg.section("mongodb")

    spark = (
        SparkSession.builder.appName(spark_cfg.get("app_name", "nids-retrain-job"))
        .master(spark_cfg.get("master", "local[*]"))
        .getOrCreate()
    )

    raw_path = lake_cfg.get("raw_parquet_path", "./data_lake/raw")
    raw_df = spark.read.option("mergeSchema", "true").parquet(raw_path)

    feature_cols = [c for c in FEATURE_COLUMNS if c in raw_df.columns]
    if "label" in raw_df.columns:
        has_label_source = "label_source" in raw_df.columns
        has_label_status = "label_status" in raw_df.columns
        has_label_confidence = "label_confidence" in raw_df.columns

        base_df = raw_df.select(
            *feature_cols,
            col("label").cast("int").alias("label"),
            (col("label_source") if has_label_source else lit("existing_label")).alias("label_source"),
            (col("label_status") if has_label_status else lit("existing_label")).alias("label_status"),
            (col("label_confidence") if has_label_confidence else lit(1.0)).cast("double").alias("label_confidence"),
        )
    else:
        base_df = _auto_label_from_rules(raw_df.select(*feature_cols), config_path=config_path)

    labeling_cfg = cfg.section("labeling")
    min_attack_label_conf = float(
        labeling_cfg.get(
            "min_training_attack_label_confidence",
            labeling_cfg.get("min_training_label_confidence", 0.75),
        )
    )
    min_benign_label_conf = float(labeling_cfg.get("min_training_benign_label_confidence", 0.55))
    base_df = base_df.filter(
        ((col("label") == lit(1)) & (col("label_confidence") >= lit(min_attack_label_conf)))
        | ((col("label") == lit(0)) & (col("label_confidence") >= lit(min_benign_label_conf)))
    )

    attack_pdf = _load_attack_samples_from_mongo(
        uri=mongo_cfg.get("uri"),
        database=mongo_cfg.get("database"),
        collection=mongo_cfg.get("attacks_collection"),
        config_path=config_path,
    )

    if not attack_pdf.empty:
        attack_sdf = spark.createDataFrame(attack_pdf)
        train_df = base_df.unionByName(attack_sdf.select(*base_df.columns), allowMissingColumns=True)
    else:
        train_df = base_df

    label_stats = train_df.groupBy("label", "label_source", "label_status").count().toPandas().to_dict("records")
    logger.info("Retrain label distribution: %s", label_stats)

    output = Path("./pipeline/artifacts")
    output.mkdir(parents=True, exist_ok=True)
    output_file = output / f"retrain_dataset_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.parquet"

    train_df.na.fill(0.0).write.mode("overwrite").parquet(str(output_file))
    spark.stop()

    return output_file


def run(config_path: str | None = None) -> Dict[str, object]:
    training_data = _prepare_training_set(config_path=config_path)
    result = train(data_path=str(training_data), config_path=config_path)
    logger.info("Retrain pipeline result: %s", result)
    return {"training_data": str(training_data), **result}


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Spark-based NIDS retraining pipeline")
    parser.add_argument("--config", default=None)
    args = parser.parse_args()

    run(config_path=args.config)


if __name__ == "__main__":
    main()
