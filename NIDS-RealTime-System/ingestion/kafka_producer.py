from __future__ import annotations

import argparse
import json
import logging
import time
from typing import Dict

from kafka import KafkaProducer

from configs.settings import load_config
from ingestion.data_simulator import TrafficSimulator


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion.producer")


def build_partition_key(event: Dict[str, object]) -> str:
    """Stable key keeps same flow family on the same Kafka partition."""
    return f"{event.get('src_ip')}:{event.get('dest_ip')}:{event.get('dest_port')}"


def create_producer(
    bootstrap_servers: list[str],
    acks: str,
    linger_ms: int,
    batch_size: int,
    compression_type: str | None,
) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks=acks,
        linger_ms=linger_ms,
        batch_size=batch_size,
        compression_type=compression_type,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def run(config_path: str | None, rate: float, count: int, malicious_ratio: float) -> None:
    config = load_config(config_path)
    kafka_cfg = config.section("kafka")

    linger_ms = int(kafka_cfg.get("producer_linger_ms", 0))
    batch_size = int(kafka_cfg.get("producer_batch_size", 4096))
    compression = str(kafka_cfg.get("producer_compression", "none")).lower()
    compression_type = None if compression in {"none", "", "null"} else compression

    producer = create_producer(
        bootstrap_servers=kafka_cfg.get("bootstrap_servers", ["localhost:9092"]),
        acks=kafka_cfg.get("producer_acks", "all"),
        linger_ms=linger_ms,
        batch_size=batch_size,
        compression_type=compression_type,
    )
    topic = kafka_cfg.get("raw_topic", "network-traffic-raw")

    simulator = TrafficSimulator(malicious_ratio=malicious_ratio)
    interval = 1.0 / rate

    logger.info("Producing events to topic=%s at %.2f msg/s", topic, rate)
    sent = 0
    started = time.time()

    next_emit = time.perf_counter()

    for event in simulator.generate(count=count):
        now = time.perf_counter()
        sleep_for = next_emit - now
        if sleep_for > 0:
            time.sleep(sleep_for)

        key = build_partition_key(event)
        producer.send(topic, key=key, value=event)
        sent += 1

        if sent % 100 == 0:
            elapsed = max(time.time() - started, 0.001)
            logger.info("Sent=%d throughput=%.2f msg/s", sent, sent / elapsed)

        next_emit += interval

    producer.flush()
    producer.close()

    elapsed = max(time.time() - started, 0.001)
    logger.info("Completed producing %d events in %.2fs", sent, elapsed)


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka producer for NIDS raw stream")
    parser.add_argument("--config", type=str, default=None, help="Path to YAML config")
    parser.add_argument("--rate", type=float, default=20.0, help="Events per second")
    parser.add_argument("--count", type=int, default=1000, help="Total events")
    parser.add_argument("--malicious-ratio", type=float, default=0.2, help="Attack ratio")
    args = parser.parse_args()

    run(
        config_path=args.config,
        rate=args.rate,
        count=args.count,
        malicious_ratio=args.malicious_ratio,
    )


if __name__ == "__main__":
    main()
