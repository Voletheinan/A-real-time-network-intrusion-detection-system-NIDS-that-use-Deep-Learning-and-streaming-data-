from __future__ import annotations

import argparse
import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict

import requests
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata, TopicPartition

from configs.settings import load_config


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("orchestration.async_inference_worker")


class AsyncInferenceWorker:
    """Consume feature vectors, call inference API concurrently, publish predictions."""

    def __init__(self, config_path: str | None = None):
        cfg = load_config(config_path)
        kafka_cfg = cfg.section("kafka")
        api_cfg = cfg.section("inference_api")
        worker_cfg = cfg.section("inference_worker")

        self.bootstrap_servers = kafka_cfg.get("bootstrap_servers", ["localhost:9092"])
        self.features_topic = kafka_cfg.get("features_topic", "network-traffic-features")
        self.predictions_topic = kafka_cfg.get("predictions_topic", "network-traffic-predictions")
        self.error_topic = kafka_cfg.get("error_topic", "network-traffic-errors")
        self.consumer_group = kafka_cfg.get("consumer_group_inference", "nids-inference-worker-group")

        base_url = str(api_cfg.get("base_url", "http://localhost:8000")).rstrip("/")
        predict_endpoint = str(api_cfg.get("predict_endpoint", "/predict"))
        self.predict_url = f"{base_url}{predict_endpoint}"

        self.timeout_seconds = float(worker_cfg.get("request_timeout_seconds", 3.0))
        self.max_concurrency = int(worker_cfg.get("max_concurrency", 32))
        self.max_poll_records = int(worker_cfg.get("max_poll_records", 200))

        self.consumer = KafkaConsumer(
            self.features_topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.consumer_group,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="latest",
            enable_auto_commit=False,
            max_poll_records=self.max_poll_records,
            session_timeout_ms=30000,
        )

        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            acks="all",
            linger_ms=0,
            batch_size=4096,
            key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

        self._semaphore = asyncio.Semaphore(self.max_concurrency)
        self._processed = 0
        self._errors = 0

        logger.info(
            "Async inference worker started | features_topic=%s | predictions_topic=%s | concurrency=%d",
            self.features_topic,
            self.predictions_topic,
            self.max_concurrency,
        )

    def _infer_one_sync(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        started = time.time()
        features = payload.get("features", {})

        response = requests.post(
            self.predict_url,
            json={"features": features},
            timeout=self.timeout_seconds,
        )
        response.raise_for_status()
        prediction = response.json()

        return {
            "ok": True,
            "flow_id": payload.get("flow_id"),
            "src_ip": payload.get("src_ip"),
            "dest_ip": payload.get("dest_ip"),
            "src_ip_origin": payload.get("src_ip_origin"),
            "dest_ip_origin": payload.get("dest_ip_origin"),
            "src_asn": payload.get("src_asn"),
            "dest_asn": payload.get("dest_asn"),
            "event_time": payload.get("event_time"),
            "window_start_ms": payload.get("window_start_ms"),
            "window_end_ms": payload.get("window_end_ms"),
            "event_count": payload.get("event_count"),
            "ground_truth_label": payload.get("ground_truth_label"),
            "ground_truth_label_name": payload.get("ground_truth_label_name"),
            "features": features,
            "prediction": prediction,
            "worker_latency_ms": (time.time() - started) * 1000.0,
        }

    async def _infer_one(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        if not payload.get("ok", False):
            return payload

        async with self._semaphore:
            try:
                return await asyncio.to_thread(self._infer_one_sync, payload)
            except Exception as exc:
                return {
                    "ok": False,
                    "error_stage": "inference_worker",
                    "error": str(exc),
                    "event_time": datetime.now(timezone.utc).isoformat(),
                    "payload": payload,
                }

    def _poll_feature_records(self) -> list[Any]:
        batch: list[Any] = []
        records_map = self.consumer.poll(timeout_ms=500, max_records=self.max_poll_records)
        for records in records_map.values():
            for record in records:
                value = record.value
                if isinstance(value, dict):
                    batch.append(record)
                else:
                    self._errors += 1
                    logger.warning(
                        "Skipping non-dict feature payload | topic=%s | partition=%s | offset=%s",
                        record.topic,
                        record.partition,
                        record.offset,
                    )
        return batch

    def _commit_batch(self, records: list[Any]) -> None:
        offsets: Dict[TopicPartition, OffsetAndMetadata] = {}
        for record in records:
            offsets[TopicPartition(record.topic, record.partition)] = OffsetAndMetadata(
                record.offset + 1,
                "features-processed",
            )

        self.consumer.commit(offsets)

    def _rewind_batch(self, records: list[Any]) -> None:
        earliest_offsets: Dict[TopicPartition, int] = {}
        for record in records:
            topic_partition = TopicPartition(record.topic, record.partition)
            earliest_offsets[topic_partition] = min(
                record.offset,
                earliest_offsets.get(topic_partition, record.offset),
            )

        for topic_partition, offset in earliest_offsets.items():
            self.consumer.seek(topic_partition, offset)

    async def run(self) -> None:
        while True:
            batch = self._poll_feature_records()
            if not batch:
                await asyncio.sleep(0.05)
                continue

            tasks = [self._infer_one(record.value) for record in batch]
            results = await asyncio.gather(*tasks, return_exceptions=False)

            try:
                for result in results:
                    self._processed += 1
                    if result.get("ok", False):
                        self.producer.send(self.predictions_topic, key=result.get("flow_id"), value=result)
                    else:
                        self._errors += 1
                        self.producer.send(self.error_topic, value=result)

                self.producer.flush()
                self._commit_batch(batch)
            except KafkaError:
                logger.exception("Failed to publish inference batch; rewinding offsets for retry")
                self._rewind_batch(batch)
                await asyncio.sleep(1.0)
                continue

            if self._processed % 200 == 0:
                logger.info(
                    "Progress | processed=%d | errors=%d | error_rate=%.2f%%",
                    self._processed,
                    self._errors,
                    100.0 * self._errors / max(self._processed, 1),
                )


def main() -> None:
    parser = argparse.ArgumentParser(description="Async inference worker for NIDS")
    parser.add_argument("--config", default=None, help="Path to system config YAML")
    args = parser.parse_args()

    worker = AsyncInferenceWorker(config_path=args.config)

    try:
        asyncio.run(worker.run())
    except KeyboardInterrupt:
        logger.info("Async inference worker interrupted")
    finally:
        try:
            worker.consumer.close()
        except Exception:
            pass
        try:
            worker.producer.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
