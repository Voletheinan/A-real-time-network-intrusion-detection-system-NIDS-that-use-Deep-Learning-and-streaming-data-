"""
Prediction Consumer - Reads predictions from Flink + applies DecisionEngine.

This service:
1. Consumes predictions from Kafka topic
2. Runs DecisionEngine logic (threshold check, severity classification)
3. Stores decisions in MongoDB, Elasticsearch, Data Lake, Feature Store
4. Sends alerts for detected attacks

Without this piece, predictions are lost!
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
from datetime import datetime
from queue import Empty, Full, Queue
import threading
import time
from typing import Dict, Any

from kafka import KafkaConsumer
from kafka.errors import KafkaError
import requests
from requests import RequestException
from kafka.structs import OffsetAndMetadata, TopicPartition

from configs.feature_schema import FeatureSchema
from configs.settings import load_config
from storage.decision_engine import DecisionEngine
from storage.mongo_connector import MongoConnector
from storage.elasticsearch_connector import ElasticsearchConnector
from storage.data_lake import DataLakeWriter
from storage.feature_store import FeatureStore


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("orchestration.prediction_consumer")


class PredictionConsumer:
    """Consumes predictions from Kafka and applies DecisionEngine."""

    SERVICE_PORT_MAP = {
        20: "FTP-Data",
        21: "FTP",
        22: "SSH",
        23: "Telnet",
        25: "SMTP",
        53: "DNS",
        80: "HTTP",
        110: "POP3",
        123: "NTP",
        143: "IMAP",
        161: "SNMP",
        389: "LDAP",
        443: "HTTPS",
        445: "SMB",
        465: "SMTPS",
        587: "Submission",
        993: "IMAPS",
        995: "POP3S",
        1433: "MSSQL",
        1521: "Oracle",
        3306: "MySQL",
        3389: "RDP",
        5432: "PostgreSQL",
        6379: "Redis",
        8080: "HTTP-Alt",
        8443: "HTTPS-Alt",
    }

    def __init__(self, config_path: str | None = None):
        """Initialize consumer and downstream storage components.
        
        Args:
            config_path: Path to system YAML config.
        """
        self.config_path = config_path
        cfg = load_config(config_path)

        storage_cfg = cfg.section("storage")
        self.enable_mongo = bool(storage_cfg.get("enable_mongo", True))
        self.enable_elasticsearch = bool(storage_cfg.get("enable_elasticsearch", True))
        self.enable_data_lake = bool(storage_cfg.get("enable_data_lake", True))
        self.enable_feature_store = bool(storage_cfg.get("enable_feature_store", True))

        # Kafka config
        kafka_cfg = cfg.section("kafka")
        self.predictions_topic = kafka_cfg.get("predictions_topic", "network-traffic-predictions")
        self.bootstrap_servers = kafka_cfg.get("bootstrap_servers", ["localhost:9092"])
        self.consumer_group = kafka_cfg.get("consumer_group_decision", "nids-decision-engine-group")

        # MongoDB config
        mongo = None
        if self.enable_mongo:
            mongo_cfg = cfg.section("mongodb")
            mongo = MongoConnector(
                uri=mongo_cfg.get("uri", "mongodb://localhost:27017"),
                database=mongo_cfg.get("database", "nids"),
                attacks_collection=mongo_cfg.get("attacks_collection", "attacks"),
                predictions_collection=mongo_cfg.get("predictions_collection", "predictions"),
            )

        # Elasticsearch config
        elastic = None
        if self.enable_elasticsearch:
            elasticsearch_cfg = cfg.section("elasticsearch")
            elastic = ElasticsearchConnector(
                hosts=elasticsearch_cfg.get("hosts", ["localhost:9200"]),
                index=elasticsearch_cfg.get("index", "nids-events"),
            )

        # Data Lake config
        lake = None
        if self.enable_data_lake:
            data_lake_cfg = cfg.section("data_lake")
            lake = DataLakeWriter(
                raw_parquet_path=data_lake_cfg.get("raw_parquet_path", "./data_lake/raw"),
                attack_parquet_path=data_lake_cfg.get("attack_parquet_path", "./data_lake/attacks"),
                feature_parquet_path=data_lake_cfg.get("feature_parquet_path", "./data_lake/features"),
            )

        # Feature Store config
        feature_store = None
        if self.enable_feature_store:
            feature_store_cfg = cfg.section("feature_store")
            feature_store = FeatureStore(
                redis_url=feature_store_cfg.get("redis_url", "redis://localhost:6379"),
                ttl_seconds=int(feature_store_cfg.get("online_ttl_seconds", feature_store_cfg.get("ttl_seconds", 3600))),
                offline_path=feature_store_cfg.get("offline_path", "./data_lake/feature_store.parquet"),
            )

        # Decision Engine config
        model_cfg = cfg.section("model")
        decision_cfg = cfg.section("decision_engine")
        labeling_cfg = cfg.section("labeling")
        self.engine = DecisionEngine(
            attack_threshold=float(decision_cfg.get("attack_threshold", model_cfg.get("attack_threshold", 0.75))),
            high_severity_threshold=float(decision_cfg.get("high_severity_threshold", model_cfg.get("high_severity_threshold", 0.9))),
            mongo=mongo,
            elastic=elastic,
            lake=lake,
            feature_store=feature_store,
            feature_schema=str(model_cfg.get("feature_schema", "engineered")),
            store_normal_predictions=bool(model_cfg.get("store_normal_predictions", False)),
            alert_callback=self._alert_callback,
        )
        self.suspicious_ports = {
            int(port)
            for port in labeling_cfg.get("suspicious_ports", [22, 23, 445, 3389])
        }
        self.attack_bytes_in_threshold = float(labeling_cfg.get("attack_bytes_in_threshold", 100000))
        self.attack_packets_in_threshold = float(labeling_cfg.get("attack_packets_in_threshold", 1000))
        self.attack_entropy_low_threshold = float(labeling_cfg.get("attack_entropy_low_threshold", 2.0))
        self.critical_attack_threshold = float(os.getenv("NIDS_CRITICAL_ATTACK_THRESHOLD", "0.95"))
        self.dashboard_alias_salt = os.getenv("NIDS_DASHBOARD_ALIAS_SALT", "nids-operator-view")

        logger.info(
            "Storage sinks | mongo=%s | elasticsearch=%s | data_lake=%s | feature_store=%s",
            self.enable_mongo,
            self.enable_elasticsearch,
            self.enable_data_lake,
            self.enable_feature_store,
        )

        self.dashboard_url = os.getenv("NIDS_DASHBOARD_URL", "").rstrip("/")
        self._dashboard_available: bool | None = None
        self._last_dashboard_warning_ts = 0.0
        self._last_dashboard_drop_warning_ts = 0.0
        self._dashboard_queue_drops = 0
        self._dashboard_queue: Queue[Dict[str, Any]] = Queue(
            maxsize=int(os.getenv("NIDS_DASHBOARD_QUEUE_SIZE", "1000"))
        )
        self._dashboard_stop_event = threading.Event()
        self._dashboard_worker: threading.Thread | None = None

        if self.dashboard_url:
            logger.info("Dashboard integration enabled | url=%s", self.dashboard_url)
            self._start_dashboard_worker()
        else:
            logger.info("Dashboard integration disabled (NIDS_DASHBOARD_URL not set)")

        self._last_status_push_ts = 0.0
        self._status_push_interval_sec = 10.0

        # Kafka Consumer
        self.consumer = None
        self._init_consumer()

        # Metrics
        self.processed_count = 0
        self.decision_count = 0
        self.error_count = 0

    def _init_consumer(self) -> None:
        """Initialize Kafka consumer with error handling."""
        try:
            self.consumer = KafkaConsumer(
                self.predictions_topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.consumer_group,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                enable_auto_commit=False,
                max_poll_records=100,
                session_timeout_ms=30000,
            )
            logger.info(
                "Kafka consumer initialized | topic=%s | brokers=%s | group=%s",
                self.predictions_topic,
                self.bootstrap_servers,
                self.consumer_group,
            )
        except KafkaError as exc:
            logger.exception("Failed to initialize Kafka consumer")
            raise

    def _alert_callback(self, decision: Dict[str, Any]) -> None:
        """Callback when attack is detected."""
        logger.warning(
            "🚨 ATTACK DETECTED | flow_id=%s | score=%.4f | severity=%s",
            decision.get("flow_id"),
            decision.get("attack_score", 0.0),
            decision.get("severity", "unknown"),
        )

    def _prepare_features_for_engine(self, raw_features: Dict[str, Any]) -> Dict[str, float]:
        """Normalize feature payload to the schema configured for DecisionEngine."""
        if not isinstance(raw_features, dict):
            raw_features = {}

        return FeatureSchema.convert_to_schema(raw_features, self.engine.feature_schema)

    @staticmethod
    def _safe_float(value: Any, default: float = 0.0) -> float:
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _safe_int(value: Any, default: int | None = None) -> int | None:
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _normalize_prediction_label(label: Any) -> str:
        normalized = str(label or "").strip().lower()
        if normalized == "attack":
            return "malicious"
        if normalized == "normal":
            return "benign"
        return normalized or "unknown"

    @staticmethod
    def _format_time_label(event_time: Any) -> str:
        if not event_time:
            return "--:--:--"

        try:
            parsed = datetime.fromisoformat(str(event_time).replace("Z", "+00:00"))
            return parsed.strftime("%H:%M:%S")
        except ValueError:
            return str(event_time)

    def _build_alias(self, raw_value: Any, prefix: str) -> str:
        if raw_value is None or str(raw_value).strip() == "":
            return f"{prefix}-UNK"

        raw_text = str(raw_value).strip()
        digest = hashlib.sha1(
            f"{self.dashboard_alias_salt}:{prefix}:{raw_text}".encode("utf-8")
        ).hexdigest()
        alias_number = int(digest[:8], 16) % 1000
        return f"{prefix}-{alias_number:03d}"

    def _map_protocol_name(self, protocol_value: Any) -> str:
        if isinstance(protocol_value, str) and protocol_value.strip():
            protocol_text = protocol_value.strip().upper()
            if protocol_text in {"TCP", "UDP", "ICMP"}:
                return protocol_text

        protocol_number = self._safe_int(protocol_value)
        protocol_map = {
            1: "ICMP",
            6: "TCP",
            17: "UDP",
        }
        return protocol_map.get(protocol_number, "Unknown")

    def _map_service_name(self, dest_port: Any, protocol_value: Any) -> str:
        port = self._safe_int(dest_port)
        if port is None:
            return "Unknown Service"

        mapped = self.SERVICE_PORT_MAP.get(port)
        if mapped:
            return mapped

        protocol_name = self._map_protocol_name(protocol_value)
        if protocol_name != "Unknown":
            return f"{protocol_name}/{port}"
        return f"Port {port}"

    def _build_level(self, attack_score: float) -> str:
        if attack_score >= self.critical_attack_threshold:
            return "Critical"
        if attack_score >= self.engine.high_severity_threshold:
            return "High"
        if attack_score >= self.engine.attack_threshold:
            return "Medium"
        return "Low"

    def _build_class_name(self, predicted_label: Any) -> str:
        normalized = self._normalize_prediction_label(predicted_label)
        if normalized == "outlier":
            return "Outlier"
        if normalized == "benign":
            return "Normal"
        return "Attack"

    def _infer_reason_codes(self, features: Dict[str, float], attack_score: float) -> list[str]:
        if not isinstance(features, dict):
            return ["insufficient_context"]

        reasons: list[str] = []
        dest_port = self._safe_int(features.get("dest_port"))
        bytes_in = self._safe_float(features.get("bytes_in"))
        num_pkts_in = self._safe_float(features.get("num_pkts_in"))
        num_pkts_out = self._safe_float(features.get("num_pkts_out"))
        entropy = self._safe_float(features.get("entropy"))
        duration = self._safe_float(features.get("duration"))
        total_packets = num_pkts_in + num_pkts_out

        if dest_port in self.suspicious_ports:
            reasons.append("suspicious_port")
        if total_packets >= self.attack_packets_in_threshold:
            reasons.append("high_packet_rate")
        if bytes_in >= self.attack_bytes_in_threshold:
            reasons.append("large_inbound_transfer")
        if entropy > 0 and entropy <= self.attack_entropy_low_threshold:
            reasons.append("low_entropy_payload")
        if duration > 0 and duration <= 0.1 and total_packets >= 100:
            reasons.append("short_burst_duration")
        if attack_score >= self.engine.high_severity_threshold:
            reasons.append("elevated_attack_score")
        elif attack_score >= self.engine.attack_threshold:
            reasons.append("moderate_attack_score")

        if not reasons:
            if attack_score >= self.engine.attack_threshold:
                reasons.append("model_flagged_traffic")
            else:
                reasons.append("within_normal_profile")

        return reasons[:3]

    def _infer_behavior(
        self,
        classification: str,
        service_name: str,
        reason_codes: list[str],
    ) -> str:
        reason_set = set(reason_codes)
        named_service = service_name if service_name != "Unknown Service" else "destination service"

        if {"high_packet_rate", "suspicious_port"}.issubset(reason_set):
            return f"Burst toward {named_service}"
        if "short_burst_duration" in reason_set or "high_packet_rate" in reason_set:
            return "Packet burst"
        if {"large_inbound_transfer", "low_entropy_payload"}.issubset(reason_set):
            return "Low-entropy bulk transfer"
        if "large_inbound_transfer" in reason_set:
            return "Large inbound transfer"
        if "suspicious_port" in reason_set:
            return f"Sensitive {named_service} access"
        if classification == "Outlier":
            return "Abnormal traffic pattern"
        if classification == "Attack":
            return "Suspicious traffic"
        return "Baseline traffic"

    def _recommend_action(
        self,
        level: str,
        classification: str,
        service_name: str,
        reason_codes: list[str],
    ) -> str:
        named_service = service_name if service_name != "Unknown Service" else "destination service"

        if level == "Critical":
            return f"Inspect {named_service} immediately; isolate host and block source if repeated"
        if level == "High":
            return f"Check {named_service} logs and consider temporary rate-limit or block"
        if level == "Medium":
            if classification == "Outlier":
                return f"Review {named_service} and monitor the source for recurrence"
            return f"Inspect {named_service} access and monitor the source closely"
        if classification == "Normal" and "within_normal_profile" in reason_codes:
            return "Continue monitoring"
        return "Monitor this flow and collect more context"

    def _build_operator_view(
        self,
        decision: Dict[str, Any],
        prediction_result: Dict[str, Any],
        features: Dict[str, float],
        src_ip_raw: Any,
        dest_ip_raw: Any,
        protocol_raw: Any,
    ) -> Dict[str, Any]:
        predicted_label = prediction_result.get("predicted_label", decision.get("predicted_label"))
        attack_score = self._safe_float(
            prediction_result.get("attack_score", decision.get("attack_score", 0.0))
        )
        classification = self._build_class_name(predicted_label)
        level = self._build_level(attack_score)
        dest_port = features.get("dest_port") if isinstance(features, dict) else None
        service_name = self._map_service_name(dest_port, protocol_raw)
        reason_codes = self._infer_reason_codes(features, attack_score)

        return {
            "time": self._format_time_label(decision.get("event_time")),
            "level": level,
            "class": classification,
            "source": self._build_alias(src_ip_raw, "SRC"),
            "destination": self._build_alias(dest_ip_raw, "DST"),
            "service": service_name,
            "behavior": self._infer_behavior(classification, service_name, reason_codes),
            "reason": " + ".join(reason_codes),
            "reason_codes": reason_codes,
            "score": f"{attack_score * 100:.0f}%",
            "action": self._recommend_action(level, classification, service_name, reason_codes),
            "protocol": self._map_protocol_name(protocol_raw),
        }

    def _push_to_dashboard(
        self,
        decision: Dict[str, Any],
        prediction_result: Dict[str, Any],
        features: Dict[str, float],
    ) -> None:
        if not self.dashboard_url:
            return

        src_ip_raw = decision.get("src_ip")
        if src_ip_raw is None and isinstance(features, dict):
            src_ip_raw = features.get("src_ip")

        dest_ip_raw = decision.get("dest_ip")
        if dest_ip_raw is None and isinstance(features, dict):
            dest_ip_raw = features.get("dest_ip")

        protocol_raw = features.get("proto") if isinstance(features, dict) else None
        source_port_raw = features.get("src_port") if isinstance(features, dict) else None
        dest_port_raw = features.get("dest_port") if isinstance(features, dict) else None
        operator_view = self._build_operator_view(
            decision=decision,
            prediction_result=prediction_result,
            features=features,
            src_ip_raw=src_ip_raw,
            dest_ip_raw=dest_ip_raw,
            protocol_raw=protocol_raw,
        )

        dashboard_payload = {
            "flow_id": decision.get("flow_id"),
            "predicted_label": prediction_result.get("predicted_label"),
            "class_id": prediction_result.get("class_id"),
            "class_name": prediction_result.get("predicted_label"),
            "attack_score": prediction_result.get("attack_score", 0.0),
            "is_attack": prediction_result.get("is_attack", False),
            "severity": decision.get("severity", "normal"),
            "event_time": decision.get("event_time"),
            "timestamp": decision.get("event_time"),
            "idempotency_key": decision.get("idempotency_key"),
            "src_ip": str(src_ip_raw) if src_ip_raw is not None else None,
            "source_ip": str(src_ip_raw) if src_ip_raw is not None else None,
            "src_port": source_port_raw,
            "dest_ip": str(dest_ip_raw) if dest_ip_raw is not None else None,
            "destination_ip": str(dest_ip_raw) if dest_ip_raw is not None else None,
            "dest_port": dest_port_raw,
            "protocol": str(protocol_raw) if protocol_raw is not None else None,
            "features": features,
            "operator_view": operator_view,
        }

        self._enqueue_dashboard_request(
            endpoint="/api/prediction",
            payload=dashboard_payload,
            request_kind="prediction",
        )

    def _push_system_status(
        self,
        *,
        kafka: bool | None = None,
        model: bool | None = None,
        mongodb: bool | None = None,
        consumer: bool | None = None,
        force: bool = False,
    ) -> None:
        """Push runtime status to dashboard at a throttled cadence."""
        if not self.dashboard_url:
            return

        now = time.time()
        if not force and (now - self._last_status_push_ts) < self._status_push_interval_sec:
            return

        payload = {
            "kafka": self.consumer is not None if kafka is None else bool(kafka),
            "model": False if model is None else bool(model),
            "mongodb": self.enable_mongo if mongodb is None else bool(mongodb),
            "consumer": True if consumer is None else bool(consumer),
        }

        if self._enqueue_dashboard_request(
            endpoint="/api/system-status",
            payload=payload,
            request_kind="status",
        ):
            self._last_status_push_ts = now

    def _start_dashboard_worker(self) -> None:
        """Start best-effort HTTP worker so dashboard calls never block Kafka consumption."""
        self._dashboard_worker = threading.Thread(
            target=self._dashboard_worker_loop,
            name="dashboard-http-worker",
            daemon=True,
        )
        self._dashboard_worker.start()

    def _enqueue_dashboard_request(
        self,
        *,
        endpoint: str,
        payload: Dict[str, Any],
        request_kind: str,
    ) -> bool:
        try:
            self._dashboard_queue.put_nowait(
                {
                    "endpoint": endpoint,
                    "payload": payload,
                    "kind": request_kind,
                }
            )
            return True
        except Full:
            self._dashboard_queue_drops += 1
            now = time.time()
            if (now - self._last_dashboard_drop_warning_ts) >= 30:
                logger.warning(
                    "Dashboard queue full; dropping %s updates | dropped=%d | queue_size=%d",
                    request_kind,
                    self._dashboard_queue_drops,
                    self._dashboard_queue.qsize(),
                )
                self._last_dashboard_drop_warning_ts = now
            return False

    def _dashboard_worker_loop(self) -> None:
        """Drain queued dashboard requests without blocking the streaming hot path."""
        session = requests.Session()

        try:
            while not self._dashboard_stop_event.is_set() or not self._dashboard_queue.empty():
                try:
                    item = self._dashboard_queue.get(timeout=0.5)
                except Empty:
                    continue

                try:
                    response = session.post(
                        f"{self.dashboard_url}{item['endpoint']}",
                        json=item["payload"],
                        timeout=3,
                    )
                    response.raise_for_status()

                    if item["kind"] == "prediction":
                        if self._dashboard_available is False:
                            logger.info("Dashboard endpoint recovered: %s", self.dashboard_url)
                        self._dashboard_available = True
                except RequestException as exc:
                    if item["kind"] == "prediction":
                        now = time.time()
                        if self._dashboard_available is not False or (now - self._last_dashboard_warning_ts) >= 30:
                            logger.warning(
                                "Failed to push prediction to dashboard endpoint (%s): %s",
                                self.dashboard_url,
                                exc,
                            )
                            self._last_dashboard_warning_ts = now
                        self._dashboard_available = False
                    else:
                        logger.debug("Failed to push system status to dashboard: %s", exc)
                finally:
                    self._dashboard_queue.task_done()
        finally:
            session.close()

    def _stop_dashboard_worker(self) -> None:
        """Wait briefly for queued dashboard updates to drain during shutdown."""
        if not self._dashboard_worker:
            return

        self._dashboard_stop_event.set()
        self._dashboard_worker.join(timeout=5)

        if self._dashboard_worker.is_alive():
            logger.warning(
                "Dashboard worker did not finish draining before shutdown | pending=%d",
                self._dashboard_queue.qsize(),
            )

    def _commit_message(self, message: Any) -> bool:
        """Commit the exact next offset only after downstream processing completed."""
        if self.consumer is None:
            return False

        topic_partition = TopicPartition(message.topic, message.partition)

        try:
            self.consumer.commit(
                {
                    topic_partition: OffsetAndMetadata(
                        message.offset + 1,
                        "prediction-processed",
                    )
                }
            )
            return True
        except KafkaError:
            logger.exception(
                "Failed to commit offset | topic=%s | partition=%s | offset=%s",
                message.topic,
                message.partition,
                message.offset,
            )
            return False

    def _rewind_message(self, message: Any) -> None:
        """Re-seek to failed offset so the message is retried instead of skipped."""
        if self.consumer is None:
            return

        topic_partition = TopicPartition(message.topic, message.partition)

        try:
            self.consumer.seek(topic_partition, message.offset)
        except KafkaError:
            logger.exception(
                "Failed to rewind consumer position | topic=%s | partition=%s | offset=%s",
                message.topic,
                message.partition,
                message.offset,
            )

    def process_prediction(self, prediction: Dict[str, Any]) -> bool:
        """Process a single prediction through DecisionEngine.
        
        Args:
            prediction: Prediction record from Flink.
        
        Returns:
            True if the message can be committed, False if it should be retried.
        """
        try:
            # Extract event features and prediction result
            # Prediction structure from Flink:
            # {
            #   "ok": True,
            #   "flow_id": "...",
            #   "event_time": "...",
            #   "window_start_ms": ...,
            #   "window_end_ms": ...,
            #   "event_count": ...,
            #   "features": {"packet_size": ..., "frequency": ..., "time_window": ...},
            #   "prediction": {"predicted_label": "normal", "class_id": 0, "attack_score": 0.15, "is_attack": False, "latency_ms": 3.42}
            # }

            if not prediction.get("ok", False):
                logger.warning("Skipping error prediction: %s", prediction.get("error"))
                return True

            raw_features = prediction.get("features", {})
            normalized_features = self._prepare_features_for_engine(raw_features)

            # Build event dict from prediction context
            event = {
                "flow_id": prediction.get("flow_id"),
                "event_time": prediction.get("event_time"),
                "window_start_ms": prediction.get("window_start_ms"),
                "window_end_ms": prediction.get("window_end_ms"),
                "event_count": prediction.get("event_count"),
                "src_ip": prediction.get("src_ip") or normalized_features.get("src_ip"),
                "dest_ip": prediction.get("dest_ip") or normalized_features.get("dest_ip"),
                "ground_truth_label": prediction.get("ground_truth_label"),
                "ground_truth_label_name": prediction.get("ground_truth_label_name"),
                "features": normalized_features,
                "inference_latency_ms": prediction.get("prediction", {}).get("latency_ms", 0),
            }

            prediction_result = prediction.get("prediction", {})

            # Process through DecisionEngine
            decision = self.engine.process(event, prediction_result)

            self.decision_count += 1
            logger.info(
                "Decision made | flow_id=%s | score=%.4f | is_attack=%s | severity=%s | latency=%.2fms",
                decision.get("flow_id"),
                decision.get("attack_score", 0.0),
                decision.get("is_attack", False),
                decision.get("severity", "unknown"),
                decision.get("decision_processing_time_ms", 0),
            )

            self._push_to_dashboard(decision, prediction_result, normalized_features)
            self._push_system_status(
                kafka=True,
                model=True,
                mongodb=self.enable_mongo,
                consumer=True,
            )

            return True

        except Exception:
            logger.exception("Error processing prediction")
            self.error_count += 1
            return False

    def run(self) -> None:
        """Main consumer loop."""
        logger.info("Starting prediction consumer loop")
        logger.info(
            "Configuration | predictions_topic=%s | attack_threshold=%.2f | high_severity_threshold=%.2f",
            self.predictions_topic,
            self.engine.attack_threshold,
            self.engine.high_severity_threshold,
        )
        self._push_system_status(
            kafka=self.consumer is not None,
            model=False,
            mongodb=self.enable_mongo,
            consumer=True,
            force=True,
        )

        try:
            for message in self.consumer:
                try:
                    self.processed_count += 1
                    prediction = message.value

                    # Process the prediction
                    handled = self.process_prediction(prediction)
                    commit_succeeded = handled and self._commit_message(message)
                    if not commit_succeeded:
                        if handled:
                            self.error_count += 1
                        self._rewind_message(message)
                        time.sleep(1.0)

                    # Log progress
                    if self.processed_count % 100 == 0:
                        logger.info(
                            "Progress | processed=%d | decisions=%d | errors=%d | success_rate=%.1f%%",
                            self.processed_count,
                            self.decision_count,
                            self.error_count,
                            100 * self.decision_count / self.processed_count if self.processed_count > 0 else 0,
                        )

                except json.JSONDecodeError as exc:
                    logger.error("Failed to decode message: %s", exc)
                    self.error_count += 1
                except Exception as exc:
                    logger.exception("Unexpected error processing message")
                    self.error_count += 1

        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        except Exception as exc:
            logger.exception("Fatal error in consumer loop")
            raise
        finally:
            self._push_system_status(
                kafka=False,
                model=False,
                mongodb=self.enable_mongo,
                consumer=False,
                force=True,
            )
            self._stop_dashboard_worker()
            if self.consumer:
                self.consumer.close()
            logger.info(
                "Consumer stopped | processed=%d | decisions=%d | errors=%d",
                self.processed_count,
                self.decision_count,
                self.error_count,
            )


def main() -> None:
    """Entry point for prediction consumer."""
    parser = argparse.ArgumentParser(
        description="Prediction Consumer - DecisionEngine integration",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Path to system_config.yaml (default: configs/system_config.yaml)",
    )
    args = parser.parse_args()

    consumer = PredictionConsumer(config_path=args.config)
    consumer.run()


if __name__ == "__main__":
    main()
