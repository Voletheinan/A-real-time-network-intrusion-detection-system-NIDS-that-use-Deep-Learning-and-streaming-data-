from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict

from pymongo import MongoClient


class MongoConnector:
    def __init__(self, uri: str, database: str, attacks_collection: str, predictions_collection: str):
        self.client = MongoClient(uri)
        self.db = self.client[database]
        self.attacks_collection = self.db[attacks_collection]
        self.predictions_collection = self.db[predictions_collection]
        self.predictions_collection.create_index("idempotency_key", unique=True, sparse=True)
        self.attacks_collection.create_index("idempotency_key", unique=True, sparse=True)
        self.predictions_collection.create_index("flow_id")
        self.attacks_collection.create_index("flow_id")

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
        - auto-accepted/model-labeled attack with confidence above threshold
          when ground truth is not strictly required.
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
                    "label_confidence": {"$gte": float(min_auto_confidence)},
                    "$or": [
                        {"label_status": {"$in": ["auto_accepted", "auto_signature"]}},
                        {"label_source": {"$in": ["model_inference", "auto_signature"]}},
                    ],
                }
            )

        query = {
            "event_time": {"$gte": timestamp_iso},
            "$or": label_filters,
        }
        return self.attacks_collection.count_documents(query)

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
