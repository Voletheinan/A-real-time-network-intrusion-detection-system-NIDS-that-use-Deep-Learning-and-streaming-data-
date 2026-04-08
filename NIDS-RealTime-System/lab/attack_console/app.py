"""FastAPI web app that exposes the Phase 2 attack console."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Optional

import requests
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

DEFAULT_ASSETS = [
    {
        "asset_id": "protected-web",
        "name": "Protected Web via Gateway",
        "attack_type": "http_flood",
        "target_url": "http://gateway/",
        "target_ip": "10.10.0.2",
        "target_port": 80,
    }
]

ATTACKER_BASE_URL = os.getenv("ATTACKER_BASE_URL", "http://attacker:8010").rstrip("/")
STATIC_DIR = Path(__file__).resolve().parent / "static"

app = FastAPI(title="Lab Attack Console", version="0.1.0")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


def _load_assets() -> list[dict[str, Any]]:
    raw_assets = os.getenv("ATTACK_CONSOLE_TARGETS")
    if not raw_assets:
        return DEFAULT_ASSETS

    try:
        parsed = json.loads(raw_assets)
    except json.JSONDecodeError as exc:  # pragma: no cover - runtime guard
        raise RuntimeError("Invalid ATTACK_CONSOLE_TARGETS JSON") from exc

    if not isinstance(parsed, list) or not parsed:
        raise RuntimeError("ATTACK_CONSOLE_TARGETS must be a non-empty JSON array")
    return parsed


ASSETS = _load_assets()


class AttackJobCreateRequest(BaseModel):
    target_asset_id: str = Field(min_length=1)
    attack_type: str = Field(default="http_flood", min_length=1)
    rate: int = Field(ge=1, le=1000)
    duration_seconds: int = Field(ge=1, le=3600)


def _asset_by_id(asset_id: str) -> dict[str, Any]:
    for asset in ASSETS:
        if asset.get("asset_id") == asset_id:
            return asset
    raise HTTPException(status_code=404, detail="Target asset not found")


def _attacker_request(method: str, path: str, payload: Optional[dict[str, Any]] = None) -> Any:
    try:
        response = requests.request(
            method=method,
            url=f"{ATTACKER_BASE_URL}{path}",
            json=payload,
            timeout=10,
        )
    except requests.RequestException as exc:
        raise HTTPException(status_code=503, detail=f"Attacker service unavailable: {exc}") from exc

    if response.status_code >= 400:
        detail: Any
        try:
            detail = response.json()
        except ValueError:
            detail = response.text
        raise HTTPException(status_code=response.status_code, detail=detail)

    if not response.content:
        return {}
    return response.json()


@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/assets")
def list_assets() -> list[dict[str, Any]]:
    return ASSETS


@app.get("/api/jobs")
def list_jobs() -> Any:
    return _attacker_request("GET", "/jobs")


@app.delete("/api/jobs")
def clear_job_history() -> Any:
    return _attacker_request("DELETE", "/jobs")


@app.post("/api/jobs", status_code=201)
def create_job(payload: AttackJobCreateRequest) -> Any:
    asset = _asset_by_id(payload.target_asset_id)
    attacker_payload = {
        "target_asset_id": asset["asset_id"],
        "target_name": asset["name"],
        "target_url": asset["target_url"],
        "target_ip": asset.get("target_ip"),
        "target_port": asset.get("target_port", 80),
        "attack_type": payload.attack_type,
        "rate": payload.rate,
        "duration_seconds": payload.duration_seconds,
        "method": "GET",
    }
    return _attacker_request("POST", "/jobs", attacker_payload)


@app.post("/api/jobs/{job_id}/stop")
def stop_job(job_id: str) -> Any:
    return _attacker_request("POST", f"/jobs/{job_id}/stop")
