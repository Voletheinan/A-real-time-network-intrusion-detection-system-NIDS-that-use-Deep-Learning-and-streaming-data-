from __future__ import annotations

import argparse
import ipaddress
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable

from pyflink.common import Time, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import MapFunction, ProcessWindowFunction
from pyflink.datastream.window import SlidingProcessingTimeWindows

from configs.feature_schema import FeatureSchema
from configs.settings import load_config
from ml.inference.artifacts import ensure_active_model_artifacts
from ml.inference.client import InferenceClient
from ml.model.features import FEATURE_COLUMNS


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("streaming.flink")


def _as_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _as_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return value != 0
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def _as_ip_number(value: Any, default: float = 0.0) -> float:
    try:
        if isinstance(value, str) and value.strip():
            return float(int(ipaddress.ip_address(value.strip())))
        return float(value)
    except (TypeError, ValueError):
        return default


def _as_protocol_number(value: Any, default: float = 0.0) -> float:
    protocol_map = {
        "icmp": 1.0,
        "tcp": 6.0,
        "udp": 17.0,
    }
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in protocol_map:
            return protocol_map[normalized]
    return _as_float(value, default)


def _normalize_truth_label(label_value: Any, label_name: Any) -> tuple[int | None, str | None]:
    if label_value is None and label_name is None:
        return None, None

    label_text = str(label_name if label_name is not None else label_value).strip().lower()
    if not label_text:
        numeric_label = int(_as_float(label_value, 0.0))
        if numeric_label in {0, 1}:
            return numeric_label, "attack" if numeric_label == 1 else "normal"
        return None, None

    if label_text in {"0", "benign", "normal", "normal traffic"}:
        return 0, "normal"
    if label_text == "outlier":
        return 1, "outlier"
    return 1, label_text


class ParseJsonEvent(MapFunction):
    """Safe JSON parser with structured error output."""

    def map(self, value: str) -> Dict[str, Any]:
        try:
            event = json.loads(value)
            if not isinstance(event, dict):
                raise ValueError("Incoming message must be a JSON object")

            event["flow_id"] = str(event.get("flow_id", "unknown-flow"))
            event["src_ip"] = _as_ip_number(event.get("src_ip", 0.0))
            event["dest_ip"] = _as_ip_number(event.get("dest_ip", 0.0))
            event["src_port"] = _as_float(event.get("src_port", 0.0))
            event["dest_port"] = _as_float(event.get("dest_port", 0.0))
            event["proto"] = _as_protocol_number(event.get("proto", 0.0))
            event["bytes_in"] = _as_float(event.get("bytes_in"))
            event["bytes_out"] = _as_float(event.get("bytes_out"))
            event["packet_size"] = _as_float(
                event.get("packet_size", event["bytes_in"] + event["bytes_out"])
            )
            truth_label, truth_label_name = _normalize_truth_label(
                event.get("label"),
                event.get("label_name"),
            )
            event["ground_truth_label"] = truth_label
            event["ground_truth_label_name"] = truth_label_name
            event["event_time"] = event.get("event_time", datetime.now(timezone.utc).isoformat())

            return {"ok": True, "data": event}
        except Exception as exc:
            logger.exception("JSON parsing failed")
            return {
                "ok": False,
                "error_stage": "parse",
                "error": str(exc),
                "raw": value,
                "event_time": datetime.now(timezone.utc).isoformat(),
            }


class SlidingFeatureEngineering(ProcessWindowFunction):
    """Build rolling features and preserve full feature vector for inference."""

    def __init__(self, target_schema: str = "full"):
        self.target_schema = target_schema

    def process(
        self,
        key: str,
        context: ProcessWindowFunction.Context,
        elements: Iterable[Dict[str, Any]],
    ) -> Iterable[Dict[str, Any]]:
        try:
            rows = list(elements)
            if not rows:
                return []

            window_start = context.window().start
            window_end = context.window().end
            window_seconds = max((window_end - window_start) / 1000.0, 0.001)

            packet_sizes = [
                _as_float(r.get("packet_size", _as_float(r.get("bytes_in")) + _as_float(r.get("bytes_out"))))
                for r in rows
            ]
            avg_packet_size = sum(packet_sizes) / len(packet_sizes)
            frequency = len(rows) / window_seconds

            latest = rows[-1]
            window_truth_labels = [
                _normalize_truth_label(row.get("ground_truth_label", row.get("label")), row.get("ground_truth_label_name", row.get("label_name")))
                for row in rows
            ]
            positive_truth_names = [name for label, name in window_truth_labels if label == 1 and name]
            truth_attack_present = any(label == 1 for label, _ in window_truth_labels)
            truth_benign_present = any(label == 0 for label, _ in window_truth_labels)
            if truth_attack_present:
                ground_truth_label = 1
                ground_truth_label_name = positive_truth_names[-1] if positive_truth_names else "attack"
            elif truth_benign_present:
                ground_truth_label = 0
                ground_truth_label_name = "normal"
            else:
                ground_truth_label = None
                ground_truth_label_name = None
            full_feature_payload = {
                col: _as_float(latest.get(col, 0.0))
                for col in FEATURE_COLUMNS
            }
            all_features = {
                **full_feature_payload,
                "packet_size": avg_packet_size,
                "frequency": frequency,
                "time_window": window_seconds,
            }
            normalized_features = FeatureSchema.convert_to_schema(all_features, self.target_schema)

            engineered = {
                "ok": True,
                "flow_id": latest.get("flow_id", key),
                "src_ip": latest.get("src_ip", "0.0.0.0"),
                "dest_ip": latest.get("dest_ip", "0.0.0.0"),
                "src_ip_origin": latest.get("src_ip_origin"),
                "dest_ip_origin": latest.get("dest_ip_origin"),
                "src_asn": latest.get("src_asn"),
                "dest_asn": latest.get("dest_asn"),
                "event_time": datetime.now(timezone.utc).isoformat(),
                "packet_size": avg_packet_size,
                "frequency": frequency,
                "time_window_seconds": window_seconds,
                "window_start_ms": window_start,
                "window_end_ms": window_end,
                "event_count": len(rows),
                "features": normalized_features,
                "ground_truth_label": ground_truth_label,
                "ground_truth_label_name": ground_truth_label_name,
            }
            return [engineered]
        except Exception as exc:
            logger.exception("Feature engineering failed for key=%s", key)
            return [
                {
                    "ok": False,
                    "error_stage": "feature_engineering",
                    "error": str(exc),
                    "window_key": key,
                    "event_time": datetime.now(timezone.utc).isoformat(),
                }
            ]


class PerEventFeatureEngineering(MapFunction):
    """Emit one feature record per input event for smoother real-time flow."""

    def __init__(self, target_schema: str = "full"):
        self.target_schema = target_schema

    def map(self, event: Dict[str, Any]) -> Dict[str, Any]:
        try:
            packet_size = _as_float(
                event.get("packet_size", _as_float(event.get("bytes_in")) + _as_float(event.get("bytes_out")))
            )

            full_feature_payload = {
                col: _as_float(event.get(col, 0.0))
                for col in FEATURE_COLUMNS
            }
            all_features = {
                **full_feature_payload,
                "packet_size": packet_size,
                "frequency": 1.0,
                "time_window": 1.0,
            }
            normalized_features = FeatureSchema.convert_to_schema(all_features, self.target_schema)

            return {
                "ok": True,
                "flow_id": event.get("flow_id", "unknown-flow"),
                "src_ip": event.get("src_ip", "0.0.0.0"),
                "dest_ip": event.get("dest_ip", "0.0.0.0"),
                "src_ip_origin": event.get("src_ip_origin"),
                "dest_ip_origin": event.get("dest_ip_origin"),
                "src_asn": event.get("src_asn"),
                "dest_asn": event.get("dest_asn"),
                "event_time": event.get("event_time", datetime.now(timezone.utc).isoformat()),
                "packet_size": packet_size,
                "frequency": 1.0,
                "time_window_seconds": 1.0,
                "window_start_ms": None,
                "window_end_ms": None,
                "event_count": 1,
                "features": normalized_features,
                "ground_truth_label": event.get("ground_truth_label"),
                "ground_truth_label_name": event.get("ground_truth_label_name"),
            }
        except Exception as exc:
            logger.exception("Per-event feature engineering failed")
            return {
                "ok": False,
                "error_stage": "feature_engineering",
                "error": str(exc),
                "event_time": datetime.now(timezone.utc).isoformat(),
            }


class CallInferenceApi(MapFunction):
    """Call ML API and produce prediction payload with robust error handling."""

    def __init__(self, config_path: str | None = None):
        self.config_path = config_path
        self.inference_mode = "api"
        self.feature_schema = "full"
        self.feature_columns = FeatureSchema.get_feature_list("full")
        self.model = None
        self.scaler = None
        self.label_names: list[str] = []
        self.benign_class_ids: set[int] = {0}
        self.expected_num_features = len(FEATURE_COLUMNS)
        self.inference: InferenceClient | None = None

    def open(self, runtime_context) -> None:
        cfg = load_config(self.config_path)
        api_cfg = cfg.section("inference_api")
        flink_cfg = cfg.section("flink")
        model_cfg = cfg.section("model")

        self.inference_mode = str(flink_cfg.get("inference_mode", "api")).strip().lower()
        self.feature_schema = str(model_cfg.get("feature_schema", "full"))
        self.feature_columns = FeatureSchema.get_feature_list(self.feature_schema)
        self.expected_num_features = int(
            model_cfg.get(
                "expected_num_features",
                3 if self.feature_schema == "engineered" else len(FEATURE_COLUMNS),
            )
        )

        if self.inference_mode == "embedded":
            import joblib
            import tensorflow as tf

            artifact_paths = ensure_active_model_artifacts(model_cfg)
            model_path = artifact_paths["active_model"]
            scaler_path = artifact_paths["active_scaler"]
            metadata_path = artifact_paths["active_metadata"]

            self.model = tf.keras.models.load_model(model_path)
            self.scaler = joblib.load(scaler_path)
            self.label_names = []
            self.benign_class_ids = {0}

            if metadata_path.exists():
                try:
                    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
                    metadata_model = metadata.get("model", {})
                    metadata_labels = metadata.get("labels", {})

                    metadata_schema = metadata_model.get("feature_schema", metadata.get("feature_schema"))
                    if metadata_schema in {"engineered", "full"}:
                        self.feature_schema = str(metadata_schema)

                    metadata_feature_columns = metadata_model.get(
                        "feature_columns",
                        metadata.get("feature_cols", []),
                    )
                    if isinstance(metadata_feature_columns, list) and metadata_feature_columns:
                        self.feature_columns = [str(name) for name in metadata_feature_columns]
                        self.expected_num_features = len(metadata_feature_columns)
                    else:
                        self.feature_columns = FeatureSchema.get_feature_list(self.feature_schema)

                    labels = metadata_labels.get("label_names", metadata.get("label_names", []))
                    if isinstance(labels, list) and labels:
                        self.label_names = [str(name) for name in labels]
                    benign_ids = metadata_labels.get("benign_class_ids", metadata.get("benign_class_ids", []))
                    if isinstance(benign_ids, list) and benign_ids:
                        self.benign_class_ids = {int(idx) for idx in benign_ids}
                    if not self.benign_class_ids:
                        benign_candidates = {"benign", "normal", "normal traffic"}
                        inferred_benign = {
                            idx
                            for idx, name in enumerate(self.label_names)
                            if name.strip().lower() in benign_candidates
                        }
                        if inferred_benign:
                            self.benign_class_ids = inferred_benign
                except Exception:
                    logger.warning("Embedded inference: failed to parse metadata labels")

            logger.info(
                "Embedded inference enabled | schema=%s | expected_features=%d",
                self.feature_schema,
                self.expected_num_features,
            )
            return

        self.inference = InferenceClient(
            base_url=api_cfg.get("base_url", "http://localhost:8000"),
            predict_endpoint=api_cfg.get("predict_endpoint", "/predict"),
            timeout=float(cfg.section("flink").get("inference_timeout_seconds", 3)),
        )
        logger.info(
            "API inference mode enabled | endpoint=%s",
            api_cfg.get("base_url", "http://localhost:8000"),
        )

    def _predict_embedded(self, features: Dict[str, Any]) -> Dict[str, Any]:
        import numpy as np

        if self.model is None or self.scaler is None:
            raise RuntimeError("Embedded model is not initialized")

        FeatureSchema.validate_numeric(features, strict=True)
        FeatureSchema.validate(features, self.feature_schema, strict=True)

        ordered_feature_names = self.feature_columns
        ordered = np.array(
            [[float(features[col]) for col in ordered_feature_names]],
            dtype=np.float32,
        )

        if ordered.shape[1] != self.expected_num_features:
            raise ValueError(
                f"Feature width mismatch: got={ordered.shape[1]} expected={self.expected_num_features}"
            )

        scaler_expected_dims = int(getattr(self.scaler, "n_features_in_", ordered.shape[1]))
        if ordered.shape[1] != scaler_expected_dims:
            raise ValueError(
                f"Scaler width mismatch: got={ordered.shape[1]} expected={scaler_expected_dims}"
            )

        started = time.time()
        scaled = self.scaler.transform(ordered)

        input_shape = getattr(self.model, "input_shape", None)
        if isinstance(input_shape, list):
            input_shape = input_shape[0]

        if isinstance(input_shape, tuple) and len(input_shape) == 3:
            expected_timesteps = input_shape[1]
            expected_features = input_shape[2]
            n_features = scaled.shape[1]

            if expected_timesteps == n_features and expected_features == 1:
                tensor = scaled.reshape((scaled.shape[0], n_features, 1))
            elif expected_timesteps == 1 and expected_features == n_features:
                tensor = scaled.reshape((scaled.shape[0], 1, n_features))
            else:
                tensor = scaled.reshape((scaled.shape[0], 1, n_features))
        else:
            tensor = scaled.reshape((scaled.shape[0], 1, scaled.shape[1]))

        probs = self.model.predict(tensor, verbose=0)[0]
        cls = int(np.argmax(probs))

        benign_prob = 0.0
        if probs.shape[0] > 0 and self.benign_class_ids:
            benign_prob = float(sum(float(probs[idx]) for idx in self.benign_class_ids if idx < probs.shape[0]))

        if probs.shape[0] > 1:
            attack_score = float(max(0.0, min(1.0, 1.0 - benign_prob)))
        else:
            attack_score = float(probs[0])

        is_attack = cls not in self.benign_class_ids
        predicted_label = (
            self.label_names[cls]
            if self.label_names and cls < len(self.label_names)
            else ("attack" if is_attack else "normal")
        )

        return {
            "predicted_label": predicted_label,
            "class_id": cls,
            "attack_score": attack_score,
            "is_attack": is_attack,
            "latency_ms": (time.time() - started) * 1000.0,
        }

    def map(self, value: Dict[str, Any]) -> Dict[str, Any]:
        if not value.get("ok", False):
            return value

        if self.inference_mode == "embedded":
            try:
                prediction = self._predict_embedded(value.get("features", {}))
                return {
                    "ok": True,
                    "flow_id": value.get("flow_id"),
                    "event_time": value.get("event_time"),
                    "window_start_ms": value.get("window_start_ms"),
                    "window_end_ms": value.get("window_end_ms"),
                    "event_count": value.get("event_count"),
                    "features": value.get("features", {}),
                    "ground_truth_label": value.get("ground_truth_label"),
                    "ground_truth_label_name": value.get("ground_truth_label_name"),
                    "prediction": prediction,
                }
            except Exception as exc:
                logger.exception("Embedded inference failed")
                return {
                    "ok": False,
                    "error_stage": "inference",
                    "error": str(exc),
                    "event_time": datetime.now(timezone.utc).isoformat(),
                    "payload": value,
                }

        if self.inference is None:
            return {
                "ok": False,
                "error_stage": "inference",
                "error": "Inference client is not initialized",
                "event_time": datetime.now(timezone.utc).isoformat(),
                "payload": value,
            }

        try:
            prediction = self.inference.predict(value.get("features", {}))
            return {
                "ok": True,
                "flow_id": value.get("flow_id"),
                "event_time": value.get("event_time"),
                "window_start_ms": value.get("window_start_ms"),
                "window_end_ms": value.get("window_end_ms"),
                "event_count": value.get("event_count"),
                "features": value.get("features", {}),
                "ground_truth_label": value.get("ground_truth_label"),
                "ground_truth_label_name": value.get("ground_truth_label_name"),
                "prediction": prediction,
            }
        except Exception as exc:
            logger.exception("Inference API call failed")
            return {
                "ok": False,
                "error_stage": "inference",
                "error": str(exc),
                "event_time": datetime.now(timezone.utc).isoformat(),
                "payload": value,
            }


def _build_kafka_sink(bootstrap_servers: list[str], topic: str) -> KafkaSink:
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(",".join(bootstrap_servers))
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def build_pipeline(config_path: str | None = None):
    cfg = load_config(config_path)
    kafka_cfg = cfg.section("kafka")
    flink_cfg = cfg.section("flink")

    bootstrap_servers = kafka_cfg.get("bootstrap_servers", ["localhost:9092"])
    raw_topic = kafka_cfg.get("raw_topic", "network-traffic-raw")
    features_topic = kafka_cfg.get("features_topic", "network-traffic-features")
    prediction_topic = kafka_cfg.get("predictions_topic", "network-traffic-predictions")
    error_topic = kafka_cfg.get("error_topic", "network-traffic-errors")
    inference_topology = str(flink_cfg.get("inference_topology", "external_worker")).strip().lower()
    model_schema = str(cfg.section("model").get("feature_schema", "full"))
    use_window_aggregation = _as_bool(flink_cfg.get("use_window_aggregation", True), default=True)
    logger.info("Feature aggregation mode | use_window_aggregation=%s", use_window_aggregation)

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(int(flink_cfg.get("parallelism", 4)))
    enable_checkpointing = _as_bool(flink_cfg.get("enable_checkpointing", True), default=True)
    checkpoint_interval_ms = int(flink_cfg.get("checkpoint_interval_ms", 10000))
    if enable_checkpointing and checkpoint_interval_ms > 0:
        env.enable_checkpointing(checkpoint_interval_ms)
    env.set_buffer_timeout(int(flink_cfg.get("buffer_timeout_ms", 50)))

    job_parameters = {
        "python.fn-execution.bundle.size": str(int(flink_cfg.get("python_bundle_size", 10))),
        "python.fn-execution.bundle.time": str(int(flink_cfg.get("python_bundle_time_ms", 100))),
    }
    env.get_config().set_global_job_parameters(job_parameters)

    env.add_jars("file:///opt/flink/lib/flink-sql-connector-kafka-3.2.0-1.19.jar")

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(",".join(bootstrap_servers))
        .set_topics(raw_topic)
        .set_group_id(kafka_cfg.get("consumer_group_flink", "nids-flink-group"))
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    prediction_sink = _build_kafka_sink(bootstrap_servers, prediction_topic)
    feature_sink = _build_kafka_sink(bootstrap_servers, features_topic)
    parse_error_sink = _build_kafka_sink(bootstrap_servers, error_topic)
    inference_error_sink = _build_kafka_sink(bootstrap_servers, error_topic)

    stream = env.from_source(source, WatermarkStrategy.no_watermarks(), "raw-kafka-source")

    parsed_stream = stream.map(ParseJsonEvent(), output_type=Types.PICKLED_BYTE_ARRAY())

    parse_error_stream = parsed_stream.filter(lambda x: not x.get("ok", False))
    (
        parse_error_stream
        .map(lambda x: json.dumps(x), output_type=Types.STRING())
        .sink_to(parse_error_sink)
        .name("parse-error-kafka-sink")
    )

    valid_stream = parsed_stream.filter(lambda x: x.get("ok", False)).map(
        lambda x: x["data"],
        output_type=Types.PICKLED_BYTE_ARRAY(),
    )

    if use_window_aggregation:
        feature_stream = (
            valid_stream
            .key_by(lambda e: f"{e.get('src_ip', '0.0.0.0')}:{e.get('dest_ip', '0.0.0.0')}:{e.get('dest_port', '0')}")
            .window(
                SlidingProcessingTimeWindows.of(
                    Time.seconds(int(flink_cfg.get("window_size_seconds", 30))),
                    Time.seconds(int(flink_cfg.get("slide_seconds", 10))),
                )
            )
            .process(SlidingFeatureEngineering(target_schema=model_schema), output_type=Types.PICKLED_BYTE_ARRAY())
        )
    else:
        feature_stream = valid_stream.map(
            PerEventFeatureEngineering(target_schema=model_schema),
            output_type=Types.PICKLED_BYTE_ARRAY(),
        )

    feature_error_stream = feature_stream.filter(lambda x: not x.get("ok", False))
    (
        feature_error_stream
        .map(lambda x: json.dumps(x), output_type=Types.STRING())
        .sink_to(parse_error_sink)
        .name("feature-error-kafka-sink")
    )

    feature_ok_stream = feature_stream.filter(lambda x: x.get("ok", False))

    if inference_topology == "external_worker":
        (
            feature_ok_stream
            .map(lambda x: json.dumps(x), output_type=Types.STRING())
            .sink_to(feature_sink)
            .name("feature-kafka-sink")
        )
    else:
        inference_stream = feature_ok_stream.map(
            CallInferenceApi(config_path=config_path),
            output_type=Types.PICKLED_BYTE_ARRAY(),
        )

        prediction_stream = inference_stream.filter(lambda x: x.get("ok", False))
        (
            prediction_stream
            .map(lambda x: json.dumps(x), output_type=Types.STRING())
            .sink_to(prediction_sink)
            .name("prediction-kafka-sink")
        )

        inference_error_stream = inference_stream.filter(lambda x: not x.get("ok", False))
        (
            inference_error_stream
            .map(lambda x: json.dumps(x), output_type=Types.STRING())
            .sink_to(inference_error_sink)
            .name("inference-error-kafka-sink")
        )

    logger.info(
        "Starting Flink NIDS job | source=%s | features=%s | prediction=%s | error=%s | topology=%s | window_aggregation=%s | checkpointing=%s",
        raw_topic,
        features_topic,
        prediction_topic,
        error_topic,
        inference_topology,
        use_window_aggregation,
        enable_checkpointing,
    )
    env.execute("nids-event-driven-flink-job")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Flink streaming job for NIDS")
    parser.add_argument("--config", default=None, help="Path to system YAML config")
    args = parser.parse_args()

    build_pipeline(config_path=args.config)


if __name__ == "__main__":
    main()
