from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path
from typing import Dict

import joblib
import numpy as np
import tensorflow as tf
import uvicorn
from core.auth import authenticate_user, create_access_token, Token, validate_password
from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, field_validator

from configs.feature_schema import FeatureSchema
from configs.settings import load_config
from ml.inference.artifacts import ensure_active_model_artifacts
from ml.model.features import FEATURE_COLUMNS


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("serving.api")


class PredictRequest(BaseModel):
    """Input request schema for inference API.
    
    Attributes:
        features: Dictionary of feature names to float values.
                  Supports both engineered features (packet_size, frequency, time_window)
                  and full feature columns list.
    """
    features: Dict[str, float]

    @field_validator("features")
    @classmethod
    def validate_features(cls, v: Dict[str, float]) -> Dict[str, float]:
        """Validate features dictionary."""
        if not v:
            raise ValueError("features dictionary cannot be empty")
        
        # Check for NaN/Inf values
        for key, value in v.items():
            if not isinstance(value, (int, float)):
                raise ValueError(f"Feature '{key}' must be numeric, got {type(value)}")
            if np.isnan(float(value)):
                raise ValueError(f"Feature '{key}' contains NaN value")
            if np.isinf(float(value)):
                raise ValueError(f"Feature '{key}' contains Inf value")
        
class LoginRequest(BaseModel):
    email: str
    password: str

    @field_validator("password")
    @classmethod
    def validate_password_strength(cls, v: str) -> str:
        if not validate_password(v):
            raise ValueError("Password must be at least 8 characters with uppercase, lowercase, and special character")
        return v


class PredictResponse(BaseModel):
    """Output response schema for inference API.
    
    Attributes:
        predicted_label: Classification result label from model metadata (or fallback label).
        class_id: Numeric class ID predicted by model.
        attack_score: Probability score for non-benign traffic (0.0-1.0).
        is_attack: Boolean flag inferred from benign class mapping.
        latency_ms: Inference latency in milliseconds.
    """
    predicted_label: str
    class_id: int
    attack_score: float
    is_attack: bool
    latency_ms: float


class ModelServer:
    """FastAPI model serving wrapper with hot-reload capability.
    
    Loads TensorFlow/Keras model and scikit-learn scaler from disk.
    Provides thread-safe inference with optional model reloading.
    """

    def __init__(self, config_path: str | None = None):
        """Initialize model server and load artifacts.
        
        Args:
            config_path: Path to system_config.yaml. Defaults to ./configs/system_config.yaml.
        
        Raises:
            FileNotFoundError: If model or scaler files don't exist.
        """
        self.config_path = config_path
        self.model = None
        self.scaler = None
        self.model_path: Path | None = None
        self.scaler_path: Path | None = None
        self.metadata_path: Path | None = None
        self.feature_schema = "engineered"
        self.feature_schema_version = FeatureSchema.SCHEMA_VERSION
        self.expected_num_features = 3
        self.feature_columns: list[str] = FeatureSchema.get_feature_list("engineered")
        self.label_names: list[str] = []
        self.benign_class_ids: set[int] = {0}
        
        # Metrics tracking
        self.inference_count = 0
        self.total_inference_time_ms = 0.0
        self.error_count = 0
        
        self.reload()

    def reload(self) -> None:
        """Reload model and scaler from disk (with hot-reload capability)."""
        try:
            cfg = load_config(self.config_path)
            model_cfg = cfg.section("model")
            artifact_paths = ensure_active_model_artifacts(model_cfg)

            self.model_path = artifact_paths["active_model"]
            self.scaler_path = artifact_paths["active_scaler"]
            self.metadata_path = artifact_paths["active_metadata"]
            self.feature_schema = str(model_cfg.get("feature_schema", "engineered"))
            self.feature_schema_version = str(model_cfg.get("feature_schema_version", FeatureSchema.SCHEMA_VERSION))
            self.feature_columns = FeatureSchema.get_feature_list(self.feature_schema)
            self.expected_num_features = int(
                model_cfg.get(
                    "expected_num_features",
                    3 if self.feature_schema == "engineered" else len(FEATURE_COLUMNS),
                )
            )

            if not self.model_path.exists():
                raise FileNotFoundError(f"Active model not found: {self.model_path}")
            if not self.scaler_path.exists():
                raise FileNotFoundError(f"Active scaler not found: {self.scaler_path}")

            logger.info("Loading model from %s", self.model_path)
            self.model = tf.keras.models.load_model(self.model_path)
            
            logger.info("Loading scaler from %s", self.scaler_path)
            self.scaler = joblib.load(self.scaler_path)

            self.label_names = []
            self.benign_class_ids = {0}
            if self.metadata_path and self.metadata_path.exists():
                try:
                    metadata = json.loads(self.metadata_path.read_text(encoding="utf-8"))
                    metadata_model = metadata.get("model", {})
                    metadata_labels = metadata.get("labels", {})

                    metadata_schema = metadata_model.get("feature_schema", metadata.get("feature_schema"))
                    if metadata_schema in {"engineered", "full"}:
                        self.feature_schema = str(metadata_schema)

                    metadata_schema_version = metadata_model.get(
                        "feature_schema_version",
                        metadata.get("feature_schema_version"),
                    )
                    if metadata_schema_version:
                        self.feature_schema_version = str(metadata_schema_version)

                    metadata_feature_columns = metadata_model.get(
                        "feature_columns",
                        metadata.get("feature_cols", []),
                    )
                    if isinstance(metadata_feature_columns, list) and metadata_feature_columns:
                        self.feature_columns = [str(name) for name in metadata_feature_columns]
                    else:
                        self.feature_columns = FeatureSchema.get_feature_list(self.feature_schema)

                    expected_num_features = metadata_model.get(
                        "expected_num_features",
                        metadata.get("num_features"),
                    )
                    if expected_num_features is not None:
                        self.expected_num_features = int(expected_num_features)
                    else:
                        self.expected_num_features = len(self.feature_columns)

                    benign_ids = metadata_labels.get("benign_class_ids", metadata.get("benign_class_ids", []))
                    if isinstance(benign_ids, list) and benign_ids:
                        self.benign_class_ids = {int(idx) for idx in benign_ids}

                    labels = metadata_labels.get("label_names", metadata.get("label_names", []))
                    if isinstance(labels, list) and labels:
                        self.label_names = [str(name) for name in labels]

                    if not self.benign_class_ids:
                        benign_candidates = {"benign", "normal", "normal traffic"}
                        inferred_benign = {
                            idx
                            for idx, name in enumerate(self.label_names)
                            if name.strip().lower() in benign_candidates
                        }
                        if inferred_benign:
                            self.benign_class_ids = inferred_benign
                except Exception:
                    logger.warning("Failed to parse model metadata for runtime parameters")
            
            logger.info(
                "Model reloaded successfully | model=%s | scaler=%s | scaler_features=%d | schema=%s | schema_version=%s | expected_features=%d",
                self.model_path.name,
                self.scaler_path.name,
                int(getattr(self.scaler, "n_features_in_", -1)),
                self.feature_schema,
                self.feature_schema_version,
                self.expected_num_features,
            )
            if self.label_names:
                logger.info(
                    "Loaded model metadata | feature_columns=%s | labels=%s | benign_ids=%s",
                    self.feature_columns,
                    self.label_names,
                    sorted(self.benign_class_ids),
                )
        except Exception as exc:
            logger.exception("Failed to reload model: %s", str(exc))
            raise

    def predict(self, features: Dict[str, float]) -> PredictResponse:
        """Perform inference on input features.
        
        Feature Engineering Support:
        - Accepts 3-feature engineered set: packet_size, frequency, time_window
        - Falls back to legacy FEATURE_COLUMNS (15-dim) if engineered set not provided
        - Handles dimensionality mismatch with padding/truncation
        
        Args:
            features: Dictionary of feature values.
        
        Returns:
            PredictResponse with predicted_label, class_id, attack_score, and latency.
        
        Raises:
            RuntimeError: If model or scaler not ready.
            ValueError: If features dict is invalid (NaN, Inf, etc).
        """
        if self.model is None or self.scaler is None:
            logger.error("Model prediction attempted but model/scaler not initialized")
            raise RuntimeError("Model not ready. Please reload model via /reload-model endpoint.")

        start_time = time.time()
        
        try:
            # Input validation
            if not features:
                raise ValueError("Empty features dictionary")
            
            logger.debug("Predict call received with %d features", len(features))

            FeatureSchema.validate_numeric(features, strict=True)
            FeatureSchema.validate(features, self.feature_schema, strict=True)

            ordered_feature_names = self.feature_columns
            ordered = np.array(
                [[float(features[col]) for col in ordered_feature_names]],
                dtype=np.float32,
            )

            if ordered.shape[1] != self.expected_num_features:
                raise ValueError(
                    f"Input feature width={ordered.shape[1]} does not match expected_num_features={self.expected_num_features}"
                )

            scaler_expected_dims = int(getattr(self.scaler, "n_features_in_", ordered.shape[1]))
            if ordered.shape[1] != scaler_expected_dims:
                raise ValueError(
                    f"Input feature width={ordered.shape[1]} does not match scaler dimensions={scaler_expected_dims}"
                )

            # Preprocessing
            scaled = self.scaler.transform(ordered)

            input_shape = getattr(self.model, "input_shape", None)
            if isinstance(input_shape, list):
                input_shape = input_shape[0]

            if isinstance(input_shape, tuple) and len(input_shape) == 3:
                expected_timesteps = input_shape[1]
                expected_features = input_shape[2]
                n_features = scaled.shape[1]

                if expected_timesteps == n_features and expected_features == 1:
                    tensor = scaled.reshape((scaled.shape[0], n_features, 1))
                elif expected_timesteps == 1 and expected_features == n_features:
                    tensor = scaled.reshape((scaled.shape[0], 1, n_features))
                else:
                    tensor = scaled.reshape((scaled.shape[0], 1, n_features))
            else:
                tensor = scaled.reshape((scaled.shape[0], 1, scaled.shape[1]))

            # Model inference (verbose=0 for latency optimization)
            probs = self.model.predict(tensor, verbose=0)[0]
            cls = int(np.argmax(probs))

            benign_prob = 0.0
            if probs.shape[0] > 0 and self.benign_class_ids:
                benign_prob = float(sum(float(probs[idx]) for idx in self.benign_class_ids if idx < probs.shape[0]))

            if probs.shape[0] > 1:
                attack_score = float(max(0.0, min(1.0, 1.0 - benign_prob)))
            else:
                attack_score = float(probs[0])

            is_attack = cls not in self.benign_class_ids
            predicted_label = (
                self.label_names[cls]
                if self.label_names and cls < len(self.label_names)
                else ("attack" if is_attack else "normal")
            )

            latency_ms = (time.time() - start_time) * 1000.0
            self.inference_count += 1
            self.total_inference_time_ms += latency_ms

            logger.info(
                "Prediction successful | class=%s | score=%.4f | latency=%.2fms | avg_latency=%.2fms",
                predicted_label,
                attack_score,
                latency_ms,
                self.total_inference_time_ms / self.inference_count,
            )

            return PredictResponse(
                predicted_label=predicted_label,
                class_id=cls,
                attack_score=attack_score,
                is_attack=is_attack,
                latency_ms=latency_ms,
            )

        except Exception as exc:
            self.error_count += 1
            logger.exception(
                "Prediction failed after %.2fms | error=%s | total_errors=%d",
                (time.time() - start_time) * 1000.0,
                str(exc),
                self.error_count,
            )
            raise


def create_app(config_path: str | None = None) -> FastAPI:
    """Create FastAPI application with NIDS inference endpoints.
    
    Args:
        config_path: Path to system configuration YAML file.
    
    Returns:
        FastAPI application instance.
    """
    app = FastAPI(
        title="NIDS Inference API",
        version="2.0.0",
        description="Real-time network intrusion detection inference service",
    )
    server = ModelServer(config_path=config_path)
    security = HTTPBearer()

    def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)):
        try:
            payload = jwt.decode(credentials.credentials, SECRET_KEY, algorithms=[ALGORITHM])
            email: str = payload.get("sub")
            if email is None:
                raise HTTPException(status_code=401, detail="Invalid authentication credentials")
        except JWTError:
            raise HTTPException(status_code=401, detail="Invalid authentication credentials")
        return email

    @app.post("/login", tags=["auth"], response_model=Token)
    def login(payload: LoginRequest):
        user = authenticate_user(payload.email, payload.password)
        if not user:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Incorrect email or password",
                headers={"WWW-Authenticate": "Bearer"},
            )
        access_token = create_access_token(data={"sub": user})
        return {"access_token": access_token, "token_type": "bearer"}

    @app.get("/health", tags=["system"])
    def health() -> Dict[str, str]:
        """Health check endpoint.
        
        Returns:
            {"status": "ok"} if service is running.
        """
        return {"status": "ok"}

    @app.post("/predict", tags=["inference"], response_model=PredictResponse)
    def predict(payload: PredictRequest, current_user: str = Depends(get_current_user)) -> PredictResponse:
        """Perform inference on network flow features.
        
        Supports two input modes:
        1. Engineered features (3-dim): packet_size, frequency, time_window
        2. Legacy feature columns (15-dim): full network flow features
        
        Args:
            payload: PredictRequest containing features dictionary.
        
        Returns:
            PredictResponse with predicted label, score, and latency.
        
        Raises:
            HTTPException 400: If input validation fails (NaN, Inf, invalid type).
            HTTPException 500: If inference fails (model error, scaler error).
        """
        try:
            return server.predict(payload.features)
        except ValueError as exc:
            logger.warning("Input validation failed: %s", str(exc))
            raise HTTPException(status_code=400, detail=f"Validation error: {str(exc)}") from exc
        except Exception as exc:
            logger.error("Inference error: %s", str(exc))
            raise HTTPException(status_code=500, detail=f"Inference failed: {str(exc)}") from exc

    @app.post("/reload-model", tags=["system"])
    def reload_model(current_user: str = Depends(get_current_user)) -> Dict[str, str]:
        """Hot-reload model and scaler from disk.
        
        Allows updating the active model without restarting the service.
        Update model files at paths specified in system_config.yaml
        (default: ./ml/model_store/active_model.keras and active_scaler.joblib).
        
        Returns:
            {"status": "reloaded"} on success.
        
        Raises:
            HTTPException 500: If model loading fails.
        """
        try:
            server.reload()
            logger.info("Model reloaded via API endpoint")
            return {"status": "reloaded"}
        except Exception as exc:
            logger.error("Failed to reload model: %s", str(exc))
            raise HTTPException(status_code=500, detail=f"Reload failed: {str(exc)}") from exc

    @app.get("/metrics", tags=["system"])
    def metrics() -> Dict[str, float | int]:
        """Get inference metrics and performance statistics.
        
        Returns:
            - inference_count: Total predictions made
            - total_inference_time_ms: Cumulative inference time
            - avg_inference_time_ms: Mean latency per prediction
            - error_count: Total failed predictions
            - error_rate: Proportion of failed predictions
        """
        total_requests = server.inference_count + server.error_count
        if total_requests == 0:
            return {
                "inference_count": 0,
                "total_inference_time_ms": 0.0,
                "avg_inference_time_ms": 0.0,
                "error_count": 0,
                "error_rate": 0.0,
            }
        
        avg_latency = server.total_inference_time_ms / server.inference_count if server.inference_count > 0 else 0.0
        error_rate = server.error_count / total_requests if total_requests > 0 else 0.0
        
        logger.info(
            "Metrics query | inferences=%d | errors=%d | error_rate=%.2f%% | avg_latency=%.2fms",
            server.inference_count,
            server.error_count,
            100 * error_rate,
            avg_latency,
        )
        
        return {
            "inference_count": server.inference_count,
            "total_inference_time_ms": server.total_inference_time_ms,
            "avg_inference_time_ms": avg_latency,
            "error_count": server.error_count,
            "error_rate": error_rate,
        }

    return app


def main() -> None:
    """Launch NIDS FastAPI inference service with Uvicorn.
    
    Example usage:
        # Default (localhost:8000 with system_config.yaml)
        python -m serving.api
        
        # Custom config and port
        python -m serving.api --config ml/config.yaml --port 8001
        
        # Bind to all interfaces
        python -m serving.api --host 0.0.0.0 --port 8000
    """
    parser = argparse.ArgumentParser(
        description="Start NIDS FastAPI inference service",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="Server host address (default: 0.0.0.0)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8000,
        help="Server port (default: 8000)",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Path to system_config.yaml (default: configs/system_config.yaml)",
    )
    parser.add_argument(
        "--reload",
        action="store_true",
        help="Enable auto-reload on file changes (development only)",
    )
    args = parser.parse_args()

    logger.info("Starting NIDS Inference API | host=%s | port=%d | config=%s", args.host, args.port, args.config or "default")
    app = create_app(config_path=args.config)
    
    logger.info("API endpoints available:")
    logger.info("  GET  /health           - Health check")
    logger.info("  POST /predict          - Inference endpoint")
    logger.info("  POST /reload-model     - Hot-reload model")
    logger.info("  GET  /metrics          - Performance metrics")
    logger.info("  GET  /docs             - Swagger UI documentation")
    logger.info("  GET  /redoc            - ReDoc documentation")
    
    uvicorn.run(app, host=args.host, port=args.port, reload=args.reload)


if __name__ == "__main__":
    main()
