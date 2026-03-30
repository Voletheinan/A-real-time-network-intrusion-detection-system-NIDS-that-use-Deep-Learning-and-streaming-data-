from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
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

from configs.settings import load_config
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


class ParseJsonEvent(MapFunction):
    """Safe JSON parser with structured error output."""

    def map(self, value: str) -> Dict[str, Any]:
        try:
            event = json.loads(value)
            if not isinstance(event, dict):
                raise ValueError("Incoming message must be a JSON object")

            event["flow_id"] = str(event.get("flow_id", "unknown-flow"))
            event["src_ip"] = str(event.get("src_ip", "0.0.0.0"))
            event["dest_ip"] = str(event.get("dest_ip", "0.0.0.0"))
            event["dest_port"] = str(int(_as_float(event.get("dest_port", 0))))
            event["bytes_in"] = _as_float(event.get("bytes_in"))
            event["bytes_out"] = _as_float(event.get("bytes_out"))
            event["packet_size"] = _as_float(
                event.get("packet_size", event["bytes_in"] + event["bytes_out"])
            )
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
            full_feature_payload = {
                col: _as_float(latest.get(col, 0.0))
                for col in FEATURE_COLUMNS
            }
            engineered = {
                "ok": True,
                "flow_id": latest.get("flow_id", key),
                "src_ip": latest.get("src_ip", "0.0.0.0"),
                "dest_ip": latest.get("dest_ip", "0.0.0.0"),
                "event_time": datetime.now(timezone.utc).isoformat(),
                "packet_size": avg_packet_size,
                "frequency": frequency,
                "time_window_seconds": window_seconds,
                "window_start_ms": window_start,
                "window_end_ms": window_end,
                "event_count": len(rows),
                "features": {
                    **full_feature_payload,
                    "packet_size": avg_packet_size,
                    "frequency": frequency,
                    "time_window": window_seconds,
                },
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


class CallInferenceApi(MapFunction):
    """Call ML API and produce prediction payload with robust error handling."""

    def __init__(self, config_path: str | None = None):
        self.config_path = config_path
        self.inference: InferenceClient | None = None

    def open(self, runtime_context) -> None:
        cfg = load_config(self.config_path)
        api_cfg = cfg.section("inference_api")
        self.inference = InferenceClient(
            base_url=api_cfg.get("base_url", "http://localhost:8000"),
            predict_endpoint=api_cfg.get("predict_endpoint", "/predict"),
            timeout=float(cfg.section("flink").get("inference_timeout_seconds", 3)),
        )
        logger.info("Inference client initialized: %s", api_cfg.get("base_url", "http://localhost:8000"))

    def map(self, value: Dict[str, Any]) -> Dict[str, Any]:
        if not value.get("ok", False):
            return value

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
    prediction_topic = kafka_cfg.get("predictions_topic", "network-traffic-predictions")
    error_topic = kafka_cfg.get("error_topic", "network-traffic-errors")

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.enable_checkpointing(int(flink_cfg.get("checkpoint_interval_ms", 10000)))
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

    feature_stream = (
        valid_stream
        .key_by(lambda e: f"{e.get('src_ip', '0.0.0.0')}:{e.get('dest_ip', '0.0.0.0')}:{e.get('dest_port', '0')}")
        .window(
            SlidingProcessingTimeWindows.of(
                Time.seconds(int(flink_cfg.get("window_size_seconds", 30))),
                Time.seconds(int(flink_cfg.get("slide_seconds", 10))),
            )
        )
        .process(SlidingFeatureEngineering(), output_type=Types.PICKLED_BYTE_ARRAY())
    )

    inference_stream = feature_stream.map(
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
        "Starting Flink NIDS job | source=%s | prediction=%s | error=%s",
        raw_topic,
        prediction_topic,
        error_topic,
    )
    env.execute("nids-event-driven-flink-job")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Flink streaming job for NIDS")
    parser.add_argument("--config", default=None, help="Path to system YAML config")
    args = parser.parse_args()

    build_pipeline(config_path=args.config)


if __name__ == "__main__":
    main()
