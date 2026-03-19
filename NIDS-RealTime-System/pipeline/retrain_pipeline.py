from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict

import pandas as pd
from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from configs.settings import load_config
from ml.training.train_cnn_lstm import train
from ml.model.features import FEATURE_COLUMNS


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("pipeline.retrain")


def _load_attack_samples_from_mongo(uri: str, database: str, collection: str) -> pd.DataFrame:
    client = MongoClient(uri)
    docs = list(client[database][collection].find({}, {"_id": 0}))
    if not docs:
        return pd.DataFrame()

    rows = []
    for doc in docs:
        features = doc.get("features", {})
        row = {k: features.get(k, 0.0) for k in FEATURE_COLUMNS}
        row["label"] = 1
        rows.append(row)
    return pd.DataFrame(rows)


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
        base_df = raw_df.select(*feature_cols, col("label").cast("int").alias("label"))
    else:
        base_df = raw_df.select(*feature_cols).withColumn("label", col("src_port") * 0)

    attack_pdf = _load_attack_samples_from_mongo(
        uri=mongo_cfg.get("uri"),
        database=mongo_cfg.get("database"),
        collection=mongo_cfg.get("attacks_collection"),
    )

    if not attack_pdf.empty:
        attack_sdf = spark.createDataFrame(attack_pdf)
        train_df = base_df.unionByName(attack_sdf.select(*base_df.columns), allowMissingColumns=True)
    else:
        train_df = base_df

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
