from __future__ import annotations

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
