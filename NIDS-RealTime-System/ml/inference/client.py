from __future__ import annotations

from typing import Any, Dict

import requests


class InferenceClient:
    def __init__(self, base_url: str, predict_endpoint: str = "/predict", timeout: float = 3.0):
        self.base_url = base_url.rstrip("/")
        self.predict_endpoint = predict_endpoint
        self.timeout = timeout

    def predict(self, features: Dict[str, Any]) -> Dict[str, Any]:
        response = requests.post(
            f"{self.base_url}{self.predict_endpoint}",
            json={"features": features},
            timeout=self.timeout,
        )
        response.raise_for_status()
        return response.json()
