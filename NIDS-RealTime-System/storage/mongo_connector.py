from __future__ import annotations

from datetime import datetime, timezone
import ipaddress
from typing import Any, Dict

from pymongo import MongoClient


class MongoConnector:
    def __init__(
        self,
        uri: str,
        database: str,
        attacks_collection: str,
        predictions_collection: str,
        protected_assets_collection: str = "protected_assets",
        security_incidents_collection: str = "security_incidents",
        protected_assets: list[Dict[str, Any]] | None = None,
    ):
        self.client = MongoClient(uri)
        self.db = self.client[database]
        self.attacks_collection = self.db[attacks_collection]
        self.predictions_collection = self.db[predictions_collection]
        self.protected_assets_collection = self.db[protected_assets_collection]
        self.security_incidents_collection = self.db[security_incidents_collection]
        self.predictions_collection.create_index("idempotency_key", unique=True, sparse=True)
        self.attacks_collection.create_index("idempotency_key", unique=True, sparse=True)
        self.predictions_collection.create_index("flow_id")
        self.attacks_collection.create_index("flow_id")
        self.protected_assets_collection.create_index("asset_id", unique=True, sparse=True)
        self.protected_assets_collection.create_index("enabled")
        self.security_incidents_collection.create_index("incident_id", unique=True, sparse=True)
        self.security_incidents_collection.create_index("flow_id")
        self.security_incidents_collection.create_index("asset_id")
        self.security_incidents_collection.create_index("status")
        self.security_incidents_collection.create_index("event_time")

        if protected_assets:
            self.seed_protected_assets(protected_assets)

    def write_prediction(self, doc: Dict[str, Any]) -> None:
        key = doc.get("idempotency_key")
        if key:
            self.predictions_collection.update_one(
                {"idempotency_key": key},
                {"$set": doc},
                upsert=True,
            )
            return
        self.predictions_collection.insert_one(doc)

    def write_attack(self, doc: Dict[str, Any]) -> None:
        key = doc.get("idempotency_key")
        if key:
            self.attacks_collection.update_one(
                {"idempotency_key": key},
                {"$set": doc},
                upsert=True,
            )
            return
        self.attacks_collection.insert_one(doc)

    def seed_protected_assets(self, assets: list[Dict[str, Any]]) -> None:
        for asset in assets:
            asset_id = asset.get("asset_id")
            if not asset_id:
                continue
            now_iso = datetime.now(timezone.utc).isoformat()
            payload = {
                **asset,
                "created_at": now_iso,
                "updated_at": now_iso,
            }
            self.protected_assets_collection.update_one(
                {"asset_id": asset_id},
                {"$setOnInsert": payload},
                upsert=True,
            )

    def resolve_protected_asset(self, ip_value: str | None) -> Dict[str, Any] | None:
        if not ip_value:
            return None

        try:
            ip_obj = ipaddress.ip_address(str(ip_value))
        except ValueError:
            return None

        candidates: list[tuple[int, int, Dict[str, Any]]] = []
        for asset in self.protected_assets_collection.find({"enabled": True}):
            cidr = asset.get("cidr")
            if not cidr:
                continue

            try:
                network = ipaddress.ip_network(str(cidr), strict=False)
            except ValueError:
                continue

            if ip_obj in network:
                candidates.append(
                    (
                        int(asset.get("priority", 0)),
                        int(network.prefixlen),
                        {
                            "asset_id": asset.get("asset_id"),
                            "name": asset.get("name"),
                            "scope_type": asset.get("scope_type"),
                            "cidr": asset.get("cidr"),
                            "service_type": asset.get("service_type"),
                            "enabled": bool(asset.get("enabled", False)),
                            "priority": int(asset.get("priority", 0)),
                            "display_url": asset.get("display_url"),
                        },
                    )
                )

        if not candidates:
            return None

        candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
        return candidates[0][2]

    def write_incident(self, doc: Dict[str, Any]) -> None:
        incident_id = doc.get("incident_id")
        if incident_id:
            self.security_incidents_collection.update_one(
                {"incident_id": incident_id},
                {"$set": doc},
                upsert=True,
            )
            return
        self.security_incidents_collection.insert_one(doc)

    def count_attacks_since(self, timestamp_iso: str) -> int:
        return self.attacks_collection.count_documents({"event_time": {"$gte": timestamp_iso}})

    def count_training_ready_attacks_since(
        self,
        timestamp_iso: str,
        *,
        require_ground_truth: bool = True,
        min_auto_confidence: float = 0.8,
    ) -> int:
        """Count attack samples suitable for retraining.

        Training-ready means either:
        - human confirmed ground-truth attack label, or
        - auto-signature attack label with confidence above threshold when
          ground truth is not strictly required.
        """
        label_filters = [
            {
                "label": 1,
                "label_status": {"$in": ["confirmed_human", "ground_truth"]},
            }
        ]
        if not require_ground_truth:
            label_filters.append(
                {
                    "label": 1,
                    "label_source": "auto_signature",
                    "label_confidence": {"$gte": float(min_auto_confidence)},
                }
            )

        query = {
            "event_time": {"$gte": timestamp_iso},
            "$or": label_filters,
        }
        return self.predictions_collection.count_documents(query)

    def apply_human_label(
        self,
        *,
        label: int,
        reviewer: str,
        flow_id: str | None = None,
        idempotency_key: str | None = None,
        notes: str | None = None,
    ) -> Dict[str, int]:
        """Apply analyst ground-truth label to both predictions and attacks collections."""
        if flow_id is None and idempotency_key is None:
            raise ValueError("Either flow_id or idempotency_key must be provided")

        selector = {"idempotency_key": idempotency_key} if idempotency_key else {"flow_id": flow_id}
        payload: Dict[str, Any] = {
            "label": int(label),
            "label_source": "human_in_the_loop",
            "label_status": "confirmed_human",
            "label_confidence": 1.0,
            "reviewed_by": reviewer,
            "reviewed_at": datetime.now(timezone.utc).isoformat(),
        }
        if notes:
            payload["review_notes"] = notes

        pred_result = self.predictions_collection.update_many(selector, {"$set": payload})
        attack_result = self.attacks_collection.update_many(selector, {"$set": payload})

        return {
            "predictions_updated": pred_result.modified_count,
            "attacks_updated": attack_result.modified_count,
        }
