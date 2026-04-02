from __future__ import annotations

import hashlib
import json
import logging
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Optional

from configs.feature_schema import FeatureSchema
from storage.data_lake import DataLakeWriter
from storage.elasticsearch_connector import ElasticsearchConnector
from storage.feature_store import FeatureStore
from storage.mongo_connector import MongoConnector


logger = logging.getLogger("decision.engine")


class DecisionEngine:
    def __init__(
        self,
        attack_threshold: float,
        high_severity_threshold: float,
        mongo: MongoConnector | None,
        elastic: ElasticsearchConnector | None,
        lake: DataLakeWriter | None,
        feature_store: FeatureStore | None,
        feature_schema: str = "engineered",
        store_normal_predictions: bool = False,
        alert_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> None:
        self.attack_threshold = attack_threshold
        self.high_severity_threshold = high_severity_threshold
        self.mongo = mongo
        self.elastic = elastic
        self.lake = lake
        self.feature_store = feature_store
        self.feature_schema = feature_schema
        self.store_normal_predictions = store_normal_predictions
        self.alert_callback = alert_callback

    def _match_protected_asset(self, event: Dict[str, Any]) -> Dict[str, Any] | None:
        if self.mongo is None:
            return None

        target_ip = event.get("dest_ip_origin") or event.get("dest_ip")
        return self.mongo.resolve_protected_asset(str(target_ip) if target_ip is not None else None)

    def _build_incident(
        self,
        *,
        decision: Dict[str, Any],
        event: Dict[str, Any],
        asset: Dict[str, Any],
        now_iso: str,
    ) -> Dict[str, Any]:
        source_ip = event.get("src_ip_origin") or event.get("src_ip")
        target_ip = event.get("dest_ip_origin") or event.get("dest_ip")
        incident_id = hashlib.sha256(
            json.dumps(
                {
                    "flow_id": decision.get("flow_id"),
                    "asset_id": asset.get("asset_id"),
                    "event_time": decision.get("event_time"),
                    "idempotency_key": decision.get("idempotency_key"),
                },
                sort_keys=True,
            ).encode("utf-8")
        ).hexdigest()

        return {
            "incident_id": incident_id,
            "idempotency_key": decision.get("idempotency_key"),
            "flow_id": decision.get("flow_id"),
            "event_time": decision.get("event_time"),
            "created_at": now_iso,
            "updated_at": now_iso,
            "status": "open",
            "source_ip": str(source_ip) if source_ip is not None else None,
            "target_ip": str(target_ip) if target_ip is not None else None,
            "src_ip_origin": event.get("src_ip_origin"),
            "dest_ip_origin": event.get("dest_ip_origin"),
            "src_asn": event.get("src_asn"),
            "dest_asn": event.get("dest_asn"),
            "asset_id": asset.get("asset_id"),
            "asset_name": asset.get("name"),
            "asset_scope_type": asset.get("scope_type"),
            "asset_cidr": asset.get("cidr"),
            "asset_service_type": asset.get("service_type"),
            "asset_priority": asset.get("priority"),
            "asset_display_url": asset.get("display_url"),
            "severity": decision.get("severity"),
            "attack_score": decision.get("attack_score"),
            "predicted_label": decision.get("predicted_label"),
        }

    def process(self, event: Dict[str, Any], prediction: Dict[str, Any]) -> Dict[str, Any]:
        started_at = time.perf_counter()
        features = event.get("features", event)
        FeatureSchema.validate_numeric(features, strict=False)
        FeatureSchema.validate(features, self.feature_schema, strict=False)

        score = float(prediction.get("attack_score", 0.0))
        attack = score >= self.attack_threshold
        now_iso = datetime.now(timezone.utc).isoformat()
        raw_truth_label = event.get("ground_truth_label")
        raw_truth_label_name = event.get("ground_truth_label_name")
        ground_truth_available = raw_truth_label in {0, 1}
        training_label = int(raw_truth_label) if ground_truth_available else (1 if attack else 0)
        label_source = "ground_truth_stream" if ground_truth_available else "model_inference"
        label_status = "ground_truth" if ground_truth_available else "pending_review"
        label_confidence = 1.0 if ground_truth_available else (score if attack else (1.0 - score))

        idempotency_key = hashlib.sha256(
            json.dumps(
                {
                    "flow_id": event.get("flow_id", "unknown"),
                    "event_time": event.get("event_time", ""),
                    "predicted_label": prediction.get("predicted_label", "unknown"),
                    "attack_score": score,
                },
                sort_keys=True,
            ).encode("utf-8")
        ).hexdigest()

        e2e_latency_ms = 0.0
        event_time_raw = event.get("event_time")
        if isinstance(event_time_raw, str):
            try:
                event_dt = datetime.fromisoformat(event_time_raw.replace("Z", "+00:00"))
                if event_dt.tzinfo is None:
                    event_dt = event_dt.replace(tzinfo=timezone.utc)
                e2e_latency_ms = max((datetime.now(timezone.utc) - event_dt).total_seconds() * 1000.0, 0.0)
            except ValueError:
                logger.debug("Unable to parse event_time for flow_id=%s", event.get("flow_id"))

        decision = {
            "flow_id": event.get("flow_id"),
            "event_time": event.get("event_time", now_iso),
            "processed_at": now_iso,
            "idempotency_key": idempotency_key,
            "src_ip": event.get("src_ip"),
            "dest_ip": event.get("dest_ip"),
            "src_ip_origin": event.get("src_ip_origin"),
            "dest_ip_origin": event.get("dest_ip_origin"),
            "src_asn": event.get("src_asn"),
            "dest_asn": event.get("dest_asn"),
            "attack_score": score,
            "predicted_label": prediction.get("predicted_label", "unknown"),
            "is_attack": attack,
            "label": training_label,
            "label_source": label_source,
            "label_status": label_status,
            "label_confidence": label_confidence,
            "ground_truth_label": training_label if ground_truth_available else None,
            "ground_truth_label_name": raw_truth_label_name if ground_truth_available else None,
            "severity": self._severity(score) if attack else "normal",
            "decision_processing_time_ms": 0.0,
            "e2e_latency_ms": e2e_latency_ms,
            "features": features,
        }
        matched_asset = self._match_protected_asset(event)
        if matched_asset is not None:
            decision["target_asset"] = matched_asset

        decision["decision_processing_time_ms"] = max((time.perf_counter() - started_at) * 1000.0, 0.0)

        if self.lake is not None:
            self.lake.write_raw(event)
            self.lake.write_features({"flow_id": event.get("flow_id"), **features})

        flow_id = str(event.get("flow_id", "unknown"))
        if self.feature_store is not None:
            self.feature_store.put_online(flow_id, features)
            self.feature_store.put_offline({"flow_id": flow_id, **features})

        if attack or self.store_normal_predictions or ground_truth_available:
            if self.mongo is not None:
                self.mongo.write_prediction(decision)
            if self.elastic is not None:
                self.elastic.write_event(decision)

        if attack:
            if matched_asset is not None and self.mongo is not None:
                incident = self._build_incident(
                    decision=decision,
                    event=event,
                    asset=matched_asset,
                    now_iso=now_iso,
                )
                self.mongo.write_incident(incident)
                decision["incident"] = incident
            if self.mongo is not None:
                self.mongo.write_attack(decision)
            if self.lake is not None:
                self.lake.write_attack(decision)
            if self.alert_callback is not None:
                self.alert_callback(decision)
            logger.warning("Attack detected flow_id=%s score=%.4f", flow_id, score)
        else:
            logger.info("Normal traffic flow_id=%s score=%.4f", flow_id, score)

        return decision

    def _severity(self, score: float) -> str:
        if score >= self.high_severity_threshold:
            return "high"
        if score >= self.attack_threshold:
            return "medium"
        return "low"
