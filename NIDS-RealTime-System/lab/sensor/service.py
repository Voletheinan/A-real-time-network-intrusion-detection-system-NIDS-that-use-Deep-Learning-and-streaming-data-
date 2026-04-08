"""Sensor service that tails gateway logs and emits raw flow events to Kafka."""

from __future__ import annotations

import argparse
import ipaddress
import json
import logging
import math
import os
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional
from uuid import uuid4

from kafka import KafkaProducer

from configs.settings import load_config


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | sensor | %(message)s",
)
logger = logging.getLogger("lab.sensor")


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _iso_to_epoch(value: str) -> float:
    return datetime.fromisoformat(value).timestamp()


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        if value in {"-", "", None}:
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        if value in {"-", "", None}:
            return default
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _shannon_entropy(values: list[str]) -> float:
    if not values:
        return 0.0

    total = float(len(values))
    counts = Counter(values)
    entropy = 0.0
    for count in counts.values():
        probability = count / total
        entropy -= probability * math.log2(probability)
    return entropy


def _parse_upstream(value: str) -> tuple[str, int]:
    if not value or value == "-":
        return "0.0.0.0", 0

    upstream = value.split(",")[0].strip()
    if ":" not in upstream:
        return upstream, 0

    host, port = upstream.rsplit(":", 1)
    return host, _safe_int(port, 0)


def _record_timestamp(record: Dict[str, Any]) -> float:
    timestamp_epoch = _safe_float(record.get("timestamp_epoch"), -1.0)
    if timestamp_epoch >= 0:
        return timestamp_epoch
    return _iso_to_epoch(str(record["timestamp"]))


def _build_partition_key(event: Dict[str, object]) -> str:
    return f"{event.get('src_ip')}:{event.get('dest_ip')}:{event.get('dest_port')}"


@dataclass
class AggregatedFlow:
    src_ip_origin: str
    dest_ip_origin: str
    src_asn: int
    dest_asn: int
    dest_port: int
    src_port: int
    proto: int
    time_start: float
    time_end: float
    request_count: int = 0
    bytes_in: int = 0
    bytes_out: int = 0
    request_times: list[float] = field(default_factory=list)
    paths: list[str] = field(default_factory=list)
    statuses: list[str] = field(default_factory=list)
    user_agents: list[str] = field(default_factory=list)
    max_request_time: float = 0.0
    total_request_time: float = 0.0

    def add(self, record: Dict[str, Any]) -> None:
        timestamp = _record_timestamp(record)
        request_time = _safe_float(record.get("request_time"), 0.0)
        self.time_end = max(self.time_end, timestamp)
        self.request_count += 1
        self.bytes_in += _safe_int(record.get("request_length"), 0)
        self.bytes_out += _safe_int(record.get("body_bytes_sent"), 0)
        self.request_times.append(timestamp)
        self.paths.append(str(record.get("request_uri", "/")))
        self.statuses.append(str(record.get("status", "0")))
        self.user_agents.append(str(record.get("http_user_agent", "")))
        self.max_request_time = max(self.max_request_time, request_time)
        self.total_request_time += request_time

    def to_event(self) -> Dict[str, Any]:
        request_times = sorted(self.request_times)
        duration = max(self.time_end - self.time_start, 0.001)
        if len(request_times) >= 2:
            avg_ipt = max(
                sum(
                    max(request_times[index] - request_times[index - 1], 0.0)
                    for index in range(1, len(request_times))
                ) / (len(request_times) - 1),
                0.0001,
            )
        else:
            avg_ipt = duration

        path_entropy = _shannon_entropy(self.paths)
        status_entropy = _shannon_entropy(self.statuses)
        user_agent_entropy = _shannon_entropy(self.user_agents)
        total_entropy = path_entropy + status_entropy + user_agent_entropy

        return {
            "flow_id": f"lab-sensor-{uuid4()}",
            "event_time": datetime.fromtimestamp(self.time_end, timezone.utc).isoformat(),
            # Preserve original IPs for dashboard, matching, and incident review.
            "src_ip_origin": self.src_ip_origin,
            "dest_ip_origin": self.dest_ip_origin,
            # Keep src_ip/dest_ip aligned with the training semantics (ASN-like IDs).
            "src_ip": self.src_asn,
            "dest_ip": self.dest_asn,
            "src_asn": self.src_asn,
            "dest_asn": self.dest_asn,
            "src_port": self.src_port,
            "dest_port": self.dest_port,
            "proto": self.proto,
            "time_start": self.time_start,
            "time_end": self.time_end,
            "duration": duration,
            "avg_ipt": avg_ipt,
            "bytes_in": self.bytes_in,
            "bytes_out": self.bytes_out,
            "num_pkts_in": self.request_count,
            "num_pkts_out": self.request_count,
            "entropy": path_entropy + status_entropy,
            "total_entropy": total_entropy,
            "request_count": self.request_count,
            "mean_request_time": self.total_request_time / max(self.request_count, 1),
            "max_request_time": self.max_request_time,
            "traffic_source": "lab_sensor",
        }


class GatewayLogSensor:
    def __init__(self, config_path: Optional[str] = None) -> None:
        cfg = load_config(config_path)
        kafka_cfg = cfg.section("kafka")
        sensor_cfg = cfg.section("sensor")

        self.log_path = Path(os.getenv("NIDS_SENSOR_LOG_PATH", sensor_cfg.get("log_path", "/var/log/nids/access.sensor.json")))
        self.poll_interval_seconds = max(
            float(os.getenv("NIDS_SENSOR_POLL_INTERVAL_SECONDS", sensor_cfg.get("poll_interval_seconds", 0.25))),
            0.05,
        )
        self.flow_window_seconds = max(
            float(os.getenv("NIDS_SENSOR_FLOW_WINDOW_SECONDS", sensor_cfg.get("flow_window_seconds", 2.0))),
            0.5,
        )
        self.idle_flush_seconds = max(
            float(os.getenv("NIDS_SENSOR_IDLE_FLUSH_SECONDS", sensor_cfg.get("idle_flush_seconds", 2.0))),
            self.flow_window_seconds,
        )
        self.read_from_start = _env_bool(
            "NIDS_SENSOR_READ_FROM_START",
            bool(sensor_cfg.get("read_from_start", False)),
        )
        self.ignore_paths = {
            str(item)
            for item in sensor_cfg.get("ignore_paths", ["/health"])
        }
        self.default_unknown_asn = int(
            os.getenv(
                "NIDS_SENSOR_DEFAULT_UNKNOWN_ASN",
                sensor_cfg.get("default_unknown_asn", 0),
            )
        )
        self.asn_mappings = self._load_asn_mappings(sensor_cfg.get("asn_mappings", []))

        linger_ms = int(kafka_cfg.get("producer_linger_ms", 0))
        batch_size = int(kafka_cfg.get("producer_batch_size", 4096))
        compression = str(kafka_cfg.get("producer_compression", "none")).lower()
        compression_type = None if compression in {"none", "", "null"} else compression

        self.topic = kafka_cfg.get("raw_topic", "network-traffic-raw")
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_cfg.get("bootstrap_servers", ["localhost:9092"]),
            acks=kafka_cfg.get("producer_acks", "all"),
            linger_ms=linger_ms,
            batch_size=batch_size,
            compression_type=compression_type,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        self.flows: dict[str, AggregatedFlow] = {}
        self.last_position = 0

    def _load_asn_mappings(self, raw_mappings: list[dict[str, Any]]) -> list[tuple[ipaddress._BaseNetwork, int]]:
        mappings: list[tuple[ipaddress._BaseNetwork, int]] = []
        for item in raw_mappings:
            try:
                cidr = str(item["cidr"]).strip()
                asn = int(item["asn"])
            except (KeyError, TypeError, ValueError):
                logger.warning("Skipping invalid ASN mapping: %s", item)
                continue

            try:
                network = ipaddress.ip_network(cidr, strict=False)
            except ValueError:
                logger.warning("Skipping invalid ASN CIDR mapping: %s", cidr)
                continue
            mappings.append((network, asn))

        return mappings

    def _resolve_asn(self, ip_value: str) -> int:
        try:
            ip_obj = ipaddress.ip_address(ip_value)
        except ValueError:
            return self.default_unknown_asn

        for network, asn in self.asn_mappings:
            if ip_obj in network:
                return asn
        return self.default_unknown_asn

    def _should_skip(self, record: Dict[str, Any]) -> bool:
        path = str(record.get("request_uri", ""))
        if path in self.ignore_paths:
            return True
        return False

    def _flow_key(self, record: Dict[str, Any], dest_ip: str, dest_port: int) -> str:
        return f"{record.get('remote_addr')}:{dest_ip}:{dest_port}:{record.get('request_method', 'GET')}"

    def _publish(self, flow_key: str) -> None:
        state = self.flows.pop(flow_key, None)
        if state is None or state.request_count <= 0:
            return

        event = state.to_event()
        partition_key = _build_partition_key(event)
        self.producer.send(self.topic, key=partition_key, value=event)
        logger.info(
            "Published sensor flow | flow_id=%s | key=%s | requests=%s | duration=%.3fs",
            event["flow_id"],
            partition_key,
            event["request_count"],
            event["duration"],
        )

    def _flush_stale_flows(self, force: bool = False) -> None:
        now = time.time()
        stale_keys: list[str] = []
        for flow_key, state in self.flows.items():
            age = now - state.time_end
            span = state.time_end - state.time_start
            if force or age >= self.idle_flush_seconds or span >= self.flow_window_seconds:
                stale_keys.append(flow_key)

        for flow_key in stale_keys:
            self._publish(flow_key)

        if stale_keys:
            self.producer.flush()

    def _process_record(self, record: Dict[str, Any]) -> None:
        if self._should_skip(record):
            return

        dest_ip, dest_port = _parse_upstream(str(record.get("upstream_addr", "")))
        timestamp = _record_timestamp(record)
        flow_key = self._flow_key(record, dest_ip, dest_port)

        state = self.flows.get(flow_key)
        if state is None:
            state = AggregatedFlow(
                src_ip_origin=str(record.get("remote_addr", "0.0.0.0")),
                dest_ip_origin=dest_ip,
                src_asn=self._resolve_asn(str(record.get("remote_addr", "0.0.0.0"))),
                dest_asn=self._resolve_asn(dest_ip),
                dest_port=dest_port,
                src_port=_safe_int(record.get("remote_port"), 0),
                proto=6,
                time_start=timestamp,
                time_end=timestamp,
            )
            self.flows[flow_key] = state
        elif (timestamp - state.time_start) >= self.flow_window_seconds:
            self._publish(flow_key)
            state = AggregatedFlow(
                src_ip_origin=str(record.get("remote_addr", "0.0.0.0")),
                dest_ip_origin=dest_ip,
                src_asn=self._resolve_asn(str(record.get("remote_addr", "0.0.0.0"))),
                dest_asn=self._resolve_asn(dest_ip),
                dest_port=dest_port,
                src_port=_safe_int(record.get("remote_port"), 0),
                proto=6,
                time_start=timestamp,
                time_end=timestamp,
            )
            self.flows[flow_key] = state

        state.add(record)

    def _open_log(self):
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        while not self.log_path.exists():
            logger.info("Waiting for gateway sensor log at %s", self.log_path)
            time.sleep(1.0)

        handle = self.log_path.open("r", encoding="utf-8")
        if self.read_from_start:
            handle.seek(0)
        else:
            handle.seek(0, os.SEEK_END)
        self.last_position = handle.tell()
        logger.info(
            "Sensor attached to log file | path=%s | read_from_start=%s | offset=%s",
            self.log_path,
            self.read_from_start,
            self.last_position,
        )
        return handle

    def run(self) -> None:
        handle = self._open_log()
        try:
            while True:
                line = handle.readline()
                if not line:
                    self._flush_stale_flows()
                    time.sleep(self.poll_interval_seconds)
                    continue

                self.last_position = handle.tell()
                try:
                    record = json.loads(line)
                    if isinstance(record, dict):
                        self._process_record(record)
                except json.JSONDecodeError:
                    logger.warning("Skipping invalid sensor log line")
        except KeyboardInterrupt:
            logger.info("Sensor interrupted by user")
        finally:
            self._flush_stale_flows(force=True)
            self.producer.flush()
            self.producer.close()
            handle.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Gateway sensor service for lab phase 3")
    parser.add_argument("--config", default=None, help="Path to system_config.yaml")
    args = parser.parse_args()

    GatewayLogSensor(config_path=args.config).run()


if __name__ == "__main__":
    main()
