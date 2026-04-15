from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict

import yaml


DEFAULT_CONFIG_PATH = Path(__file__).with_name("system_config.yaml")


@dataclass
class AppConfig:
    raw: Dict[str, Any]

    def section(self, name: str) -> Dict[str, Any]:
        return self.raw.get(name, {})


def _parse_bool_env(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    return default


def _deep_merge_dicts(base: Dict[str, Any], overlay: Dict[str, Any]) -> Dict[str, Any]:
    merged = dict(base)
    for key, value in overlay.items():
        current = merged.get(key)
        if isinstance(current, dict) and isinstance(value, dict):
            merged[key] = _deep_merge_dicts(current, value)
        else:
            merged[key] = value
    return merged


def _apply_file_overlays(config: Dict[str, Any]) -> Dict[str, Any]:
    """
    Merge one or more YAML overlays before env overrides.

    Set NIDS_CONFIG_OVERLAY to a comma-separated list of YAML files when a
    deployment needs to override nested sections such as sensor ASN mappings or
    protected asset URLs without editing system_config.yaml directly.
    """
    raw_overlays = os.getenv("NIDS_CONFIG_OVERLAY", "").strip()
    if not raw_overlays:
        return config

    merged = dict(config)
    for entry in raw_overlays.split(","):
        overlay_path = Path(entry.strip())
        if not overlay_path:
            continue

        with overlay_path.open("r", encoding="utf-8") as f:
            overlay = yaml.safe_load(f) or {}

        if not isinstance(overlay, dict):
            raise ValueError(f"Overlay config must be a mapping: {overlay_path}")

        merged = _deep_merge_dicts(merged, overlay)

    return merged


def _apply_env_overrides(config: Dict[str, Any]) -> Dict[str, Any]:
    """
    Override selected config values from environment variables.
    This keeps local defaults in YAML while allowing runtime updates.
    """
    kafka = config.setdefault("kafka", {})
    if os.getenv("NIDS_KAFKA_BOOTSTRAP"):
        kafka["bootstrap_servers"] = os.getenv("NIDS_KAFKA_BOOTSTRAP", "localhost:9092").split(",")
    if os.getenv("NIDS_KAFKA_RAW_TOPIC"):
        kafka["raw_topic"] = os.getenv("NIDS_KAFKA_RAW_TOPIC", "network-traffic-raw")
    if os.getenv("NIDS_KAFKA_PREDICTION_TOPIC"):
        kafka["predictions_topic"] = os.getenv("NIDS_KAFKA_PREDICTION_TOPIC", "network-traffic-predictions")
    if os.getenv("NIDS_KAFKA_ERROR_TOPIC"):
        kafka["error_topic"] = os.getenv("NIDS_KAFKA_ERROR_TOPIC", "network-traffic-errors")
    if os.getenv("NIDS_KAFKA_RETRAIN_TOPIC"):
        kafka["retrain_topic"] = os.getenv("NIDS_KAFKA_RETRAIN_TOPIC", "network-model-retrain")

    inference_api = config.setdefault("inference_api", {})
    if os.getenv("NIDS_INFERENCE_BASE_URL"):
        inference_api["base_url"] = os.getenv("NIDS_INFERENCE_BASE_URL")

    mongodb = config.setdefault("mongodb", {})
    if os.getenv("NIDS_MONGODB_URI"):
        mongodb["uri"] = os.getenv("NIDS_MONGODB_URI")

    elasticsearch = config.setdefault("elasticsearch", {})
    if os.getenv("NIDS_ELASTICSEARCH_HOSTS"):
        elasticsearch["hosts"] = os.getenv("NIDS_ELASTICSEARCH_HOSTS", "http://localhost:9200").split(",")

    feature_store = config.setdefault("feature_store", {})
    if os.getenv("NIDS_REDIS_URL"):
        feature_store["redis_url"] = os.getenv("NIDS_REDIS_URL")

    mlflow = config.setdefault("mlflow", {})
    if os.getenv("NIDS_MLFLOW_URI"):
        mlflow["tracking_uri"] = os.getenv("NIDS_MLFLOW_URI")

    model = config.setdefault("model", {})
    if os.getenv("NIDS_MODEL_ACTIVE_PATH"):
        model["active_model_path"] = os.getenv("NIDS_MODEL_ACTIVE_PATH")
    if os.getenv("NIDS_MODEL_SCALER_PATH"):
        model["active_scaler_path"] = os.getenv("NIDS_MODEL_SCALER_PATH")
    if os.getenv("NIDS_MODEL_METADATA_PATH"):
        model["active_metadata_path"] = os.getenv("NIDS_MODEL_METADATA_PATH")
    if os.getenv("NIDS_MODEL_SEED_PATH"):
        model["seed_model_path"] = os.getenv("NIDS_MODEL_SEED_PATH")
    if os.getenv("NIDS_MODEL_SEED_SCALER_PATH"):
        model["seed_scaler_path"] = os.getenv("NIDS_MODEL_SEED_SCALER_PATH")
    if os.getenv("NIDS_MODEL_SEED_METADATA_PATH"):
        model["seed_metadata_path"] = os.getenv("NIDS_MODEL_SEED_METADATA_PATH")

    decision_engine = config.setdefault("decision_engine", {})
    if os.getenv("NIDS_LOW_SEVERITY_THRESHOLD"):
        decision_engine["low_severity_threshold"] = float(os.getenv("NIDS_LOW_SEVERITY_THRESHOLD", "0.55"))
    if os.getenv("NIDS_ATTACK_THRESHOLD"):
        decision_engine["attack_threshold"] = float(os.getenv("NIDS_ATTACK_THRESHOLD", "0.75"))
    if os.getenv("NIDS_HIGH_SEVERITY_THRESHOLD"):
        decision_engine["high_severity_threshold"] = float(os.getenv("NIDS_HIGH_SEVERITY_THRESHOLD", "0.9"))
    if os.getenv("NIDS_CRITICAL_SEVERITY_THRESHOLD"):
        decision_engine["critical_severity_threshold"] = float(os.getenv("NIDS_CRITICAL_SEVERITY_THRESHOLD", "0.95"))
    if os.getenv("NIDS_CRITICAL_AUTO_ACTION"):
        decision_engine["critical_auto_action"] = os.getenv("NIDS_CRITICAL_AUTO_ACTION")

    training = config.setdefault("training", {})
    if os.getenv("NIDS_ENABLE_RETRAIN") is not None:
        training["enable_retrain"] = _parse_bool_env(os.getenv("NIDS_ENABLE_RETRAIN"), True)
    if os.getenv("NIDS_RETRAIN_INTERVAL_MINUTES"):
        training["retrain_interval_minutes"] = int(os.getenv("NIDS_RETRAIN_INTERVAL_MINUTES", "30"))
    if os.getenv("NIDS_MIN_ATTACK_SAMPLES"):
        training["min_attack_samples"] = int(os.getenv("NIDS_MIN_ATTACK_SAMPLES", "200"))

    return config


def load_config(config_path: str | Path | None = None) -> AppConfig:
    path = Path(config_path) if config_path else DEFAULT_CONFIG_PATH
    with path.open("r", encoding="utf-8") as f:
        config = yaml.safe_load(f) or {}

    return AppConfig(raw=_apply_env_overrides(_apply_file_overlays(config)))
