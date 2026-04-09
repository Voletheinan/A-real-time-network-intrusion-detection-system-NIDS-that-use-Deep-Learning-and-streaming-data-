from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict

import pandas as pd
import redis

# Simple feature store that supports both online (Redis) and offline (Parquet) storage of features
class FeatureStore:
    def __init__(self, redis_url: str, ttl_seconds: int, offline_path: str):
        self.redis_client = redis.from_url(redis_url, decode_responses=True)
        self.ttl_seconds = ttl_seconds
        self.offline_path = Path(offline_path)
        self.offline_path.parent.mkdir(parents=True, exist_ok=True)

    def put_online(self, entity_id: str, features: Dict[str, Any]) -> None:
        key = f"features:{entity_id}"
        self.redis_client.setex(key, self.ttl_seconds, json.dumps(features))

    def get_online(self, entity_id: str) -> Dict[str, Any] | None:
        value = self.redis_client.get(f"features:{entity_id}")
        return json.loads(value) if value else None

    def put_offline(self, features: Dict[str, Any]) -> None:
        df_new = pd.DataFrame([features])
        if self.offline_path.exists():
            df_old = pd.read_parquet(self.offline_path)
            df_out = pd.concat([df_old, df_new], ignore_index=True)
        else:
            df_out = df_new
        df_out.to_parquet(self.offline_path, index=False)
