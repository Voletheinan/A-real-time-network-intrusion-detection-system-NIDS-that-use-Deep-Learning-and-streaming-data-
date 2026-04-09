from __future__ import annotations

import argparse
import json
import logging
import random
import time
from typing import Dict, Sequence

from kafka import KafkaProducer

from configs.settings import load_config
from ingestion.data_simulator import TrafficSimulator
from ingestion.historical_profile import HistoricalProfileSource


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion.producer")

def build_partition_key(event: Dict[str, object]) -> str:
    """Stable key keeps same flow family on the same Kafka partition."""
    return f"{event.get('src_ip')}:{event.get('dest_ip')}:{event.get('dest_port')}"

# Factory function to create a KafkaProducer with specified configuration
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


def _normalize_dataset_paths(dataset_paths: Sequence[str] | str | None) -> list[str]:
    if dataset_paths is None:
        return []
    if isinstance(dataset_paths, str):
        return [dataset_paths]
    return [str(path) for path in dataset_paths if str(path).strip()]


def run(
    config_path: str | None,
    rate: float,
    count: int,
    malicious_ratio: float,
    *,
    mode: str | None = None,
    dataset_paths: Sequence[str] | None = None,
    replay_speed: float | None = None,
    max_gap_seconds: float | None = None,
    loop_forever: bool = False,
    chunk_size: int | None = None,
    min_rate: float | None = None,
    max_rate: float | None = None,
) -> None:
    config = load_config(config_path)
    kafka_cfg = config.section("kafka")
    ingestion_cfg = config.section("ingestion")

    linger_ms = int(kafka_cfg.get("producer_linger_ms", 0))
    batch_size = int(kafka_cfg.get("producer_batch_size", 4096))
    compression = str(kafka_cfg.get("producer_compression", "none")).lower()
    compression_type = None if compression in {"none", "", "null"} else compression
    emission_mode = str(mode or ingestion_cfg.get("mode", "fixed")).strip().lower()

    producer = create_producer(
        bootstrap_servers=kafka_cfg.get("bootstrap_servers", ["localhost:9092"]),
        acks=kafka_cfg.get("producer_acks", "all"),
        linger_ms=linger_ms,
        batch_size=batch_size,
        compression_type=compression_type,
    )
    topic = kafka_cfg.get("raw_topic", "network-traffic-raw")
    requested_count = None if count <= 0 else count

    sent = 0
    started = time.time()

    if emission_mode == "historical_profile":
        configured_paths = _normalize_dataset_paths(dataset_paths)
        if not configured_paths:
            configured_paths = _normalize_dataset_paths(
                ingestion_cfg.get("dataset_paths") or ingestion_cfg.get("dataset_path")
            )
        if not configured_paths:
            raise ValueError(
                "historical_profile mode requires --dataset-path or ingestion.dataset_paths in config"
            )

        source = HistoricalProfileSource(
            configured_paths,
            replay_speed=float(replay_speed or ingestion_cfg.get("replay_speed", 1.0)),
            chunk_size=int(chunk_size or ingestion_cfg.get("chunk_size", 50_000)),
            loop_forever=bool(loop_forever or ingestion_cfg.get("loop", False)),
            max_gap_seconds=(
                float(max_gap_seconds)
                if max_gap_seconds is not None
                else ingestion_cfg.get("max_gap_seconds")
            ),
        )

        logger.info(
            "Producing events to topic=%s using historical profile | files=%d | replay_speed=%.2fx | loop=%s | count=%s",
            topic,
            len(source.files),
            source.replay_speed,
            source.loop_forever,
            "infinite" if requested_count is None else requested_count,
        )

        for record in source.iter_replay_records(count=requested_count):
            if record.gap_seconds > 0:
                time.sleep(record.gap_seconds)

            event = source.materialize_event(record.payload, sequence_number=sent + 1)
            key = build_partition_key(event)
            producer.send(topic, key=key, value=event)
            sent += 1

            if sent % 100 == 0:
                elapsed = max(time.time() - started, 0.001)
                logger.info(
                    "Sent=%d throughput=%.2f msg/s last_gap=%.4fs profile=%s",
                    sent,
                    sent / elapsed,
                    record.gap_seconds,
                    event.get("profile_source"),
                )
    else:
        simulator = TrafficSimulator(malicious_ratio=malicious_ratio)
        next_emit = time.perf_counter()

        if emission_mode == "random":
            min_rate_value = float(min_rate if min_rate is not None else ingestion_cfg.get("min_rate", 1.0))
            max_rate_value = float(max_rate if max_rate is not None else ingestion_cfg.get("max_rate", 20.0))
            if min_rate_value <= 0 or max_rate_value <= 0:
                raise ValueError("Random rate range must be > 0")
            if min_rate_value > max_rate_value:
                raise ValueError("min_rate cannot be greater than max_rate")

            current_rate = random.uniform(min_rate_value, max_rate_value)
            logger.info(
                "Producing events to topic=%s using random-rate simulator | range=%.2f-%.2f msg/s | count=%s",
                topic,
                min_rate_value,
                max_rate_value,
                "infinite" if requested_count is None else requested_count,
            )

            for event in simulator.generate(count=requested_count):
                now = time.perf_counter()
                sleep_for = next_emit - now
                if sleep_for > 0:
                    time.sleep(sleep_for)

                key = build_partition_key(event)
                producer.send(topic, key=key, value=event)
                sent += 1

                if sent % 100 == 0:
                    elapsed = max(time.time() - started, 0.001)
                    logger.info(
                        "Sent=%d throughput=%.2f msg/s current_rate=%.2f msg/s",
                        sent,
                        sent / elapsed,
                        current_rate,
                    )

                current_rate = random.uniform(min_rate_value, max_rate_value)
                next_emit = max(next_emit, time.perf_counter()) + (1.0 / current_rate)
        else:
            interval = 1.0 / rate
            logger.info(
                "Producing events to topic=%s at %.2f msg/s using fixed-rate simulator | count=%s",
                topic,
                rate,
                "infinite" if requested_count is None else requested_count,
            )

            for event in simulator.generate(count=requested_count):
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
    parser.add_argument(
        "--mode",
        type=str,
        default=None,
        choices=["fixed", "random", "historical_profile"],
        help="Emission mode. fixed uses synthetic simulator; random varies rate per event; historical_profile replays timing from CSV/Parquet",
    )
    parser.add_argument("--rate", type=float, default=20.0, help="Events per second")
    parser.add_argument("--min-rate", type=float, default=None, help="Minimum events per second for random mode")
    parser.add_argument("--max-rate", type=float, default=None, help="Maximum events per second for random mode")
    parser.add_argument("--count", type=int, default=1000, help="Total events. Use 0 for infinite mode")
    parser.add_argument("--malicious-ratio", type=float, default=0.2, help="Attack ratio")
    parser.add_argument(
        "--dataset-path",
        action="append",
        default=None,
        help="CSV/Parquet file, directory, or glob pattern used by historical_profile mode. Can be repeated.",
    )
    parser.add_argument(
        "--replay-speed",
        type=float,
        default=None,
        help="Speed-up factor for historical profile replay. 10 means 10x faster than original timing.",
    )
    parser.add_argument(
        "--max-gap-seconds",
        type=float,
        default=None,
        help="Optional cap for long idle periods during historical replay.",
    )
    parser.add_argument(
        "--loop",
        action="store_true",
        help="Loop through the historical profile continuously.",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=None,
        help="CSV chunk size for historical profile mode.",
    )
    args = parser.parse_args()

    run(
        config_path=args.config,
        rate=args.rate,
        count=args.count,
        malicious_ratio=args.malicious_ratio,
        mode=args.mode,
        dataset_paths=args.dataset_path,
        replay_speed=args.replay_speed,
        max_gap_seconds=args.max_gap_seconds,
        loop_forever=args.loop,
        chunk_size=args.chunk_size,
        min_rate=args.min_rate,
        max_rate=args.max_rate,
    )


if __name__ == "__main__":
    main()
