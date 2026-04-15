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
        low_severity_threshold: float,
        critical_severity_threshold: float,
        critical_auto_action: str,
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
        self.low_severity_threshold = low_severity_threshold
        self.critical_severity_threshold = critical_severity_threshold
        self.critical_auto_action = str(critical_auto_action or "block_source").strip().lower() or "block_source"
        self.mongo = mongo
        self.elastic = elastic
        self.lake = lake
        self.feature_store = feature_store
        self.feature_schema = feature_schema
        self.store_normal_predictions = store_normal_predictions
        self.alert_callback = alert_callback

<<<<<<< HEAD
=======
    def _severity(self, score: float) -> str:
        if score >= self.critical_severity_threshold:
            return "critical"
        if score >= self.high_severity_threshold:
            return "high"
        if score >= self.attack_threshold:
            return "medium"
        if score >= self.low_severity_threshold:
            return "low"
        return "normal"

    def _response_policy(self, score: float, severity: str) -> Dict[str, Any]:
        if severity == "critical":
            summary = (
                f"Critical risk ({score:.2f}) exceeded {self.critical_severity_threshold:.2f}; "
                f"automatic {self.critical_auto_action} applied and administrator notification required."
            )
            return {
                "response_mode": "automatic_mitigation",
                "dashboard_visibility": "critical",
                "notification_required": True,
                "notification_status": "pending",
                "auto_action_type": self.critical_auto_action,
                "auto_executed": True,
                "recommended_action": self.critical_auto_action,
                "policy_summary": summary,
                "promote_to_incident": True,
                "record_only": False,
            }

        if severity == "high":
            summary = (
                f"High risk ({score:.2f}) exceeded {self.high_severity_threshold:.2f}; "
                "escalate to administrators for urgent review."
            )
            return {
                "response_mode": "admin_notification",
                "dashboard_visibility": "elevated",
                "notification_required": True,
                "notification_status": "pending",
                "auto_action_type": None,
                "auto_executed": False,
                "recommended_action": "notify_admin",
                "policy_summary": summary,
                "promote_to_incident": True,
                "record_only": False,
            }

        if severity == "medium":
            summary = (
                f"Medium risk ({score:.2f}) exceeded {self.attack_threshold:.2f}; "
                "surface on dashboard for analyst review without auto-mitigation."
            )
            return {
                "response_mode": "dashboard_review",
                "dashboard_visibility": "incident_queue",
                "notification_required": False,
                "notification_status": "not_required",
                "auto_action_type": None,
                "auto_executed": False,
                "recommended_action": "review_on_dashboard",
                "policy_summary": summary,
                "promote_to_incident": True,
                "record_only": False,
            }

        if severity == "low":
            summary = (
                f"Low risk ({score:.2f}) exceeded {self.low_severity_threshold:.2f}; "
                "record in telemetry only to reduce false positives."
            )
            return {
                "response_mode": "record_only",
                "dashboard_visibility": "record_only",
                "notification_required": False,
                "notification_status": "not_required",
                "auto_action_type": None,
                "auto_executed": False,
                "recommended_action": "record_only",
                "policy_summary": summary,
                "promote_to_incident": False,
                "record_only": True,
            }

        return {
            "response_mode": "baseline_monitoring",
            "dashboard_visibility": "baseline",
            "notification_required": False,
            "notification_status": "not_required",
            "auto_action_type": None,
            "auto_executed": False,
            "recommended_action": "monitor",
            "policy_summary": "Baseline traffic; no alert escalation required.",
            "promote_to_incident": False,
            "record_only": False,
        }

    def _incident_status_for_action(self, action_type: str | None) -> str:
        if action_type == "block_source":
            return "blocked"
        if action_type == "rate_limit":
            return "reviewed"
        return "open"

>>>>>>> main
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
<<<<<<< HEAD
=======
        features = decision.get("features") if isinstance(decision.get("features"), dict) else {}
        policy_action = None
        if decision.get("auto_executed") and decision.get("auto_action_type"):
            policy_action = {
                "action_id": f"{decision.get('flow_id', 'unknown')}:policy:{decision.get('auto_action_type')}:{int(datetime.now(timezone.utc).timestamp() * 1000)}",
                "incident_id": None,
                "flow_id": decision.get("flow_id"),
                "action_type": decision.get("auto_action_type"),
                "reviewer": "system-policy",
                "notes": decision.get("policy_summary"),
                "created_at": now_iso,
                "source_ip": str(source_ip) if source_ip is not None else None,
                "target_ip": str(target_ip) if target_ip is not None else None,
                "asset_id": asset.get("asset_id"),
                "automation": True,
            }
>>>>>>> main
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
<<<<<<< HEAD
=======
        if policy_action is not None:
            policy_action["incident_id"] = incident_id

        incident_status = "open"
        last_action_type = None
        last_action_notes = None
        last_action_by = None
        auto_action_applied_at = None
        auto_action_applied_by = None

        if policy_action is not None:
            incident_status = self._incident_status_for_action(policy_action["action_type"])
            last_action_type = policy_action["action_type"]
            last_action_notes = policy_action["notes"]
            last_action_by = policy_action["reviewer"]
            auto_action_applied_at = now_iso
            auto_action_applied_by = policy_action["reviewer"]
>>>>>>> main

        return {
            "incident_id": incident_id,
            "idempotency_key": decision.get("idempotency_key"),
            "flow_id": decision.get("flow_id"),
            "event_time": decision.get("event_time"),
            "created_at": now_iso,
            "updated_at": now_iso,
<<<<<<< HEAD
            "status": "open",
=======
            "status": incident_status,
>>>>>>> main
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
<<<<<<< HEAD
=======
            "processed_at": decision.get("processed_at"),
            "e2e_latency_ms": decision.get("e2e_latency_ms"),
            "decision_processing_time_ms": decision.get("decision_processing_time_ms"),
            "inference_latency_ms": event.get("inference_latency_ms"),
            "label_source": decision.get("label_source"),
            "label_status": decision.get("label_status"),
            "label_confidence": decision.get("label_confidence"),
            "ground_truth_label": decision.get("ground_truth_label"),
            "ground_truth_label_name": decision.get("ground_truth_label_name"),
            "is_attack": decision.get("is_attack"),
            "response_mode": decision.get("response_mode"),
            "dashboard_visibility": decision.get("dashboard_visibility"),
            "notification_required": decision.get("notification_required"),
            "notification_status": decision.get("notification_status"),
            "auto_action_type": decision.get("auto_action_type"),
            "auto_executed": decision.get("auto_executed"),
            "recommended_action": decision.get("recommended_action"),
            "policy_summary": decision.get("policy_summary"),
            "last_action_type": last_action_type,
            "last_action_notes": last_action_notes,
            "last_action_by": last_action_by,
            "auto_action_applied_at": auto_action_applied_at,
            "auto_action_applied_by": auto_action_applied_by,
            "protocol": features.get("proto"),
            "src_port": features.get("src_port"),
            "dest_port": features.get("dest_port"),
            "avg_ipt": features.get("avg_ipt"),
            "bytes_in": features.get("bytes_in"),
            "bytes_out": features.get("bytes_out"),
            "num_pkts_in": features.get("num_pkts_in"),
            "num_pkts_out": features.get("num_pkts_out"),
            "entropy": features.get("entropy"),
            "total_entropy": features.get("total_entropy"),
            "duration": features.get("duration"),
            "time_start": features.get("time_start"),
            "time_end": features.get("time_end"),
            "packet_size": event.get("packet_size"),
            "frequency": event.get("frequency"),
            "time_window": event.get("time_window_seconds"),
            "time_window_seconds": event.get("time_window_seconds"),
            "event_count": event.get("event_count"),
            "window_start_ms": event.get("window_start_ms"),
            "window_end_ms": event.get("window_end_ms"),
            "features": features,
            "action_history": [policy_action] if policy_action is not None else [],
>>>>>>> main
        }

    def process(self, event: Dict[str, Any], prediction: Dict[str, Any]) -> Dict[str, Any]:
        started_at = time.perf_counter()
        features = event.get("features", event)
        FeatureSchema.validate_numeric(features, strict=False)
        FeatureSchema.validate(features, self.feature_schema, strict=False)

        score = float(prediction.get("attack_score", 0.0))
        severity = self._severity(score)
        attack = score >= self.attack_threshold
        response_policy = self._response_policy(score, severity)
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
            "severity": severity,
            "decision_processing_time_ms": 0.0,
            "e2e_latency_ms": e2e_latency_ms,
            "features": features,
            **response_policy,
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

        if attack or response_policy.get("record_only") or self.store_normal_predictions or ground_truth_available:
            if self.mongo is not None:
                self.mongo.write_prediction(decision)
            if self.elastic is not None:
                self.elastic.write_event(decision)

        if attack:
<<<<<<< HEAD
            if matched_asset is not None and self.mongo is not None:
=======
            if matched_asset is not None and self.mongo is not None and response_policy.get("promote_to_incident"):
>>>>>>> main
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
            if self.alert_callback is not None and decision.get("notification_required"):
                self.alert_callback(decision)
            if severity == "critical":
                logger.warning(
                    "Critical attack detected | flow_id=%s | score=%.4f | auto_action=%s",
                    flow_id,
                    score,
                    decision.get("auto_action_type"),
                )
            elif severity == "high":
                logger.warning("High attack detected flow_id=%s score=%.4f", flow_id, score)
            else:
                logger.warning("Attack detected flow_id=%s score=%.4f", flow_id, score)
        else:
            if severity == "low":
                logger.info("Low-risk alert recorded flow_id=%s score=%.4f", flow_id, score)
            else:
                logger.info("Normal traffic flow_id=%s score=%.4f", flow_id, score)

        return decision
