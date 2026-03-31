from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Dict

import requests
from kafka import KafkaProducer

from configs.settings import load_config
from pipeline.retrain_pipeline import run as run_retrain
from storage.mongo_connector import MongoConnector


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("orchestration.continuous")


def _producer(bootstrap_servers: list[str]) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def _trigger_model_reload(config_path: str | None = None) -> None:
    cfg = load_config(config_path)
    api_cfg = cfg.section("inference_api")
    url = f"{api_cfg.get('base_url', 'http://localhost:8000')}/reload-model"
    response = requests.post(url, timeout=10)
    response.raise_for_status()


def loop(config_path: str | None = None) -> None:
    cfg = load_config(config_path)

    kafka_cfg = cfg.section("kafka")
    mongo_cfg = cfg.section("mongodb")
    train_cfg = cfg.section("training")

    mongo = MongoConnector(
        uri=mongo_cfg.get("uri"),
        database=mongo_cfg.get("database"),
        attacks_collection=mongo_cfg.get("attacks_collection"),
        predictions_collection=mongo_cfg.get("predictions_collection"),
    )

    producer = _producer(kafka_cfg.get("bootstrap_servers", ["localhost:9092"]))
    retrain_topic = kafka_cfg.get("retrain_topic", "network-model-retrain")

    enable_retrain = bool(train_cfg.get("enable_retrain", True))
    interval_minutes = int(train_cfg.get("retrain_interval_minutes", 30))
    min_samples = int(train_cfg.get("min_attack_samples", 200))
    require_ground_truth = bool(train_cfg.get("require_ground_truth_for_retrain", True))
    min_auto_label_confidence = float(cfg.section("labeling").get("auto_signature_min_confidence", 0.8))

    logger.info(
        "Starting continuous-learning loop enabled=%s interval=%s min samples=%s require_ground_truth=%s",
        enable_retrain,
        interval_minutes,
        min_samples,
        require_ground_truth,
    )

    last_check = datetime.now(timezone.utc) - timedelta(minutes=interval_minutes)

    while True:
        try:
            if not enable_retrain:
                logger.info("Retrain is disabled by configuration; skipping this cycle")
                time.sleep(interval_minutes * 60)
                continue

            now = datetime.now(timezone.utc)
            if require_ground_truth:
                attacks = mongo.count_training_ready_attacks_since(
                    last_check.isoformat(),
                    require_ground_truth=require_ground_truth,
                    min_auto_confidence=min_auto_label_confidence,
                )
                logger.info("Training-ready attack samples since %s: %d", last_check.isoformat(), attacks)
            else:
                attacks = mongo.count_training_ready_attacks_since(
                    last_check.isoformat(),
                    require_ground_truth=False,
                    min_auto_confidence=min_auto_label_confidence,
                )
                logger.info("Training-ready attack samples since %s: %d", last_check.isoformat(), attacks)

            if attacks >= min_samples:
                logger.warning("Retrain triggered with %d attack samples", attacks)
                result: Dict[str, object] = run_retrain(config_path=config_path)
                promoted = bool(result.get("promoted", False))

                if promoted:
                    try:
                        _trigger_model_reload(config_path=config_path)
                        logger.info("Inference API model reloaded after retrain")
                    except Exception as exc:
                        logger.exception("Model reload failed after retrain")
                        producer.send(
                            retrain_topic,
                            {
                                "event_type": "model_retrain_reload_failed",
                                "event_time": now.isoformat(),
                                "attacks_used": attacks,
                                "result": result,
                                "error": str(exc),
                            },
                        )
                        producer.flush()
                        last_check = now
                        time.sleep(interval_minutes * 60)
                        continue

                producer.send(
                    retrain_topic,
                    {
                        "event_type": "model_retrained",
                        "event_time": now.isoformat(),
                        "attacks_used": attacks,
                        "result": result,
                    },
                )
                producer.flush()
                last_check = now
            else:
                logger.info("Not enough attack samples for retrain")
        except Exception as exc:
            logger.exception("Continuous-learning loop failed and will retry")
            producer.send(
                retrain_topic,
                {
                    "event_type": "model_retrain_failed",
                    "event_time": datetime.now(timezone.utc).isoformat(),
                    "error": str(exc),
                },
            )
            producer.flush()

        time.sleep(interval_minutes * 60)


def main() -> None:
    parser = argparse.ArgumentParser(description="Continuous learning orchestrator")
    parser.add_argument("--config", default=None)
    args = parser.parse_args()

    loop(config_path=args.config)


if __name__ == "__main__":
    main()
