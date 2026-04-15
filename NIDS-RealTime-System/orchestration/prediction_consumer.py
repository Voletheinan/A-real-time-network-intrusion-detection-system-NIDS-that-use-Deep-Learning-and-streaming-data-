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
import json
import logging
import os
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
                protected_assets_collection=mongo_cfg.get("protected_assets_collection", "protected_assets"),
                security_incidents_collection=mongo_cfg.get("security_incidents_collection", "security_incidents"),
                protected_assets=cfg.section("protected_assets"),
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
        self.engine = DecisionEngine(
            attack_threshold=float(decision_cfg.get("attack_threshold", model_cfg.get("attack_threshold", 0.75))),
            high_severity_threshold=float(decision_cfg.get("high_severity_threshold", model_cfg.get("high_severity_threshold", 0.9))),
            low_severity_threshold=float(decision_cfg.get("low_severity_threshold", 0.55)),
            critical_severity_threshold=float(decision_cfg.get("critical_severity_threshold", 0.95)),
            critical_auto_action=str(decision_cfg.get("critical_auto_action", "block_source")),
            mongo=mongo,
            elastic=elastic,
            lake=lake,
            feature_store=feature_store,
            feature_schema=str(model_cfg.get("feature_schema", "engineered")),
            store_normal_predictions=bool(model_cfg.get("store_normal_predictions", False)),
            alert_callback=self._alert_callback,
        )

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
            "🚨 ADMIN ESCALATION | flow_id=%s | score=%.4f | severity=%s | auto_action=%s",
            decision.get("flow_id"),
            decision.get("attack_score", 0.0),
            decision.get("severity", "unknown"),
            decision.get("auto_action_type"),
        )

    def _prepare_features_for_engine(self, raw_features: Dict[str, Any]) -> Dict[str, float]:
        """Normalize feature payload to the schema configured for DecisionEngine."""
        if not isinstance(raw_features, dict):
            raw_features = {}

        return FeatureSchema.convert_to_schema(raw_features, self.engine.feature_schema)

    def _push_to_dashboard(
        self,
        decision: Dict[str, Any],
        prediction_result: Dict[str, Any],
        features: Dict[str, float],
    ) -> None:
        if not self.dashboard_url:
            return

        src_ip_raw = decision.get("src_ip_origin") or decision.get("src_ip")
        if src_ip_raw is None and isinstance(features, dict):
            src_ip_raw = features.get("src_ip_origin", features.get("src_ip"))

        dest_ip_raw = decision.get("dest_ip_origin") or decision.get("dest_ip")
        if dest_ip_raw is None and isinstance(features, dict):
            dest_ip_raw = features.get("dest_ip_origin", features.get("dest_ip"))

        protocol_raw = features.get("proto") if isinstance(features, dict) else None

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
            "src_ip_origin": decision.get("src_ip_origin"),
            "dest_ip_origin": decision.get("dest_ip_origin"),
            "src_asn": decision.get("src_asn"),
            "dest_asn": decision.get("dest_asn"),
            "src_ip": str(src_ip_raw) if src_ip_raw is not None else None,
            "source_ip": str(src_ip_raw) if src_ip_raw is not None else None,
            "dest_ip": str(dest_ip_raw) if dest_ip_raw is not None else None,
            "destination_ip": str(dest_ip_raw) if dest_ip_raw is not None else None,
            "protocol": str(protocol_raw) if protocol_raw is not None else None,
            "target_asset": decision.get("target_asset"),
<<<<<<< HEAD
=======
            "response_mode": decision.get("response_mode"),
            "dashboard_visibility": decision.get("dashboard_visibility"),
            "notification_required": decision.get("notification_required"),
            "notification_status": decision.get("notification_status"),
            "auto_action_type": decision.get("auto_action_type"),
            "auto_executed": decision.get("auto_executed"),
            "recommended_action": decision.get("recommended_action"),
            "policy_summary": decision.get("policy_summary"),
>>>>>>> main
            "features": features,
        }

        self._enqueue_dashboard_request(
            endpoint="/api/prediction",
            payload=dashboard_payload,
            request_kind="prediction",
        )

        incident = decision.get("incident")
        if isinstance(incident, dict):
            self._enqueue_dashboard_request(
                endpoint="/api/incidents",
                payload=incident,
                request_kind="incident",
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

                    if item["kind"] in {"prediction", "incident"}:
                        if self._dashboard_available is False:
                            logger.info("Dashboard endpoint recovered: %s", self.dashboard_url)
                        self._dashboard_available = True
                except RequestException as exc:
                    if item["kind"] in {"prediction", "incident"}:
                        now = time.time()
                        if self._dashboard_available is not False or (now - self._last_dashboard_warning_ts) >= 30:
                            logger.warning(
                                "Failed to push %s to dashboard endpoint (%s): %s",
                                item["kind"],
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
                "src_ip": prediction.get("src_ip_origin") or prediction.get("src_ip") or normalized_features.get("src_ip_origin") or normalized_features.get("src_ip"),
                "dest_ip": prediction.get("dest_ip_origin") or prediction.get("dest_ip") or normalized_features.get("dest_ip_origin") or normalized_features.get("dest_ip"),
                "src_ip_origin": prediction.get("src_ip_origin"),
                "dest_ip_origin": prediction.get("dest_ip_origin"),
                "src_asn": prediction.get("src_asn"),
                "dest_asn": prediction.get("dest_asn"),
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
            while True:
                records = self.consumer.poll(timeout_ms=1000, max_records=100)
                if not records:
                    self._push_system_status(
                        kafka=True,
                        model=True,
                        mongodb=self.enable_mongo,
                        consumer=True,
                    )
                    continue

                for _topic_partition, batch in records.items():
                    for message in batch:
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
