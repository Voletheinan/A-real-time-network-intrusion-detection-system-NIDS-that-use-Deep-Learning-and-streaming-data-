from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any, Dict


def _optional_path(value: Any) -> Path | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in {"none", "null"}:
        return None
    return Path(text)


def artifact_ready(path: Path | None) -> bool:
    return path is not None and path.exists() and path.is_file() and path.stat().st_size > 0


def ensure_active_model_artifacts(model_cfg: Dict[str, Any]) -> dict[str, Path | None]:
    active_model = Path(model_cfg.get("active_model_path", "./ml/model_store/active_model.keras"))
    active_scaler = Path(model_cfg.get("active_scaler_path", "./ml/model_store/active_scaler.joblib"))
    active_metadata = Path(model_cfg.get("active_metadata_path", "./ml/model_store/active_metadata.json"))

    seed_model = _optional_path(model_cfg.get("seed_model_path"))
    seed_scaler = _optional_path(model_cfg.get("seed_scaler_path"))
    seed_metadata = _optional_path(model_cfg.get("seed_metadata_path"))

    active_model.parent.mkdir(parents=True, exist_ok=True)
    active_scaler.parent.mkdir(parents=True, exist_ok=True)
    active_metadata.parent.mkdir(parents=True, exist_ok=True)

    if not artifact_ready(active_model):
        if not artifact_ready(seed_model):
            raise FileNotFoundError(
                f"Active model not found or empty: {active_model}. Seed model not available: {seed_model}"
            )
        shutil.copy2(seed_model, active_model)

    if not artifact_ready(active_scaler):
        if not artifact_ready(seed_scaler):
            raise FileNotFoundError(
                f"Active scaler not found or empty: {active_scaler}. Seed scaler not available: {seed_scaler}"
            )
        shutil.copy2(seed_scaler, active_scaler)

    if not artifact_ready(active_metadata) and artifact_ready(seed_metadata):
        shutil.copy2(seed_metadata, active_metadata)

    return {
        "active_model": active_model,
        "active_scaler": active_scaler,
        "active_metadata": active_metadata,
        "seed_model": seed_model,
        "seed_scaler": seed_scaler,
        "seed_metadata": seed_metadata,
    }
