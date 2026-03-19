"""
Feature Schema Validator - Ensures consistency between training and inference.

This module:
1. Defines feature schemas (engineered vs full)
2. Validates incoming features before inference
3. Converts between schema formats if needed
4. Tracks schema versions for model compatibility
"""

from __future__ import annotations

import logging
from enum import Enum
from typing import Dict, List, Set

from ml.model.features import FEATURE_COLUMNS


logger = logging.getLogger("configs.feature_schema")


class FeatureSchemaType(str, Enum):
    """Feature schema types."""
    ENGINEERED = "engineered"  # 3 features: packet_size, frequency, time_window
    FULL = "full"              # 15 features: legacy FEATURE_COLUMNS


class FeatureSchema:
    """Feature schema definition and validation."""

    # Engineered feature set from Flink
    ENGINEERED_FEATURES = ["packet_size", "frequency", "time_window"]
    ENGINEERED_FEATURE_COUNT = 3

    # Full feature set (legacy)
    FULL_FEATURES = FEATURE_COLUMNS
    FULL_FEATURE_COUNT = len(FEATURE_COLUMNS)

    # Schema version for tracking
    SCHEMA_VERSION = "1.0"

    @staticmethod
    def get_schema_info(schema_type: str | FeatureSchemaType) -> Dict[str, object]:
        """Get schema information.
        
        Args:
            schema_type: Either "engineered" or "full".
        
        Returns:
            Dictionary with schema details.
        """
        if isinstance(schema_type, str):
            schema_type = FeatureSchemaType(schema_type)

        if schema_type == FeatureSchemaType.ENGINEERED:
            return {
                "type": "engineered",
                "version": FeatureSchema.SCHEMA_VERSION,
                "features": FeatureSchema.ENGINEERED_FEATURES,
                "num_features": FeatureSchema.ENGINEERED_FEATURE_COUNT,
                "description": "Engineered features from Flink sliding window aggregation",
            }
        else:  # FULL
            return {
                "type": "full",
                "version": FeatureSchema.SCHEMA_VERSION,
                "features": FeatureSchema.FULL_FEATURES,
                "num_features": FeatureSchema.FULL_FEATURE_COUNT,
                "description": "Full feature set from LuFlow dataset (legacy)",
            }

    @staticmethod
    def validate(
        features: Dict[str, float],
        expected_schema: str | FeatureSchemaType,
        strict: bool = True,
    ) -> bool:
        """Validate features match expected schema.
        
        Args:
            features: Feature dictionary to validate.
            expected_schema: Expected schema type ("engineered" or "full").
            strict: If True, raise exception on validation failure.
                   If False, return False on failure.
        
        Returns:
            True if valid, False otherwise.
        
        Raises:
            ValueError: If strict=True and validation fails.
        """
        if isinstance(expected_schema, str):
            expected_schema = FeatureSchemaType(expected_schema)

        if expected_schema == FeatureSchemaType.ENGINEERED:
            expected_features = set(FeatureSchema.ENGINEERED_FEATURES)
        else:
            expected_features = set(FeatureSchema.FULL_FEATURES)

        provided_features = set(features.keys())
        missing = expected_features - provided_features
        extra = provided_features - expected_features

        if missing or extra:
            error_msg = f"Feature schema mismatch for {expected_schema.value}"
            if missing:
                error_msg += f" | missing: {missing}"
            if extra:
                error_msg += f" | extra: {extra}"

            if strict:
                raise ValueError(error_msg)
            else:
                logger.warning(error_msg)
                return False

        return True

    @staticmethod
    def validate_numeric(
        features: Dict[str, float],
        strict: bool = True,
    ) -> bool:
        """Validate that all feature values are valid floats (no NaN/Inf).
        
        Args:
            features: Feature dictionary.
            strict: If True, raise exception on validation failure.
        
        Returns:
            True if all valid, False otherwise.
        
        Raises:
            ValueError: If strict=True and validation fails.
        """
        import numpy as np

        invalid = []
        for key, value in features.items():
            try:
                fval = float(value)
                if np.isnan(fval):
                    invalid.append((key, "NaN"))
                elif np.isinf(fval):
                    invalid.append((key, "Inf"))
            except (TypeError, ValueError):
                invalid.append((key, f"{type(value).__name__}"))

        if invalid:
            error_msg = f"Invalid numeric values: {invalid}"
            if strict:
                raise ValueError(error_msg)
            else:
                logger.warning(error_msg)
                return False

        return True

    @staticmethod
    def detect_schema(features: Dict[str, float]) -> FeatureSchemaType:
        """Auto-detect which schema the features match.
        
        Args:
            features: Feature dictionary.
        
        Returns:
            Detected schema type.
        
        Raises:
            ValueError: If features don't match any known schema.
        """
        feature_keys = set(features.keys())
        engineered_keys = set(FeatureSchema.ENGINEERED_FEATURES)
        full_keys = set(FeatureSchema.FULL_FEATURES)

        # Check if matches engineered exactly
        if feature_keys == engineered_keys:
            return FeatureSchemaType.ENGINEERED

        # Check if matches full exactly
        if feature_keys == full_keys:
            return FeatureSchemaType.FULL

        # Check if subset of engineered (partial)
        if feature_keys.issubset(engineered_keys):
            logger.warning("Features match engineered schema but incomplete")
            return FeatureSchemaType.ENGINEERED

        # Check if subset of full (partial)
        if feature_keys.issubset(full_keys):
            logger.warning("Features match full schema but incomplete")
            return FeatureSchemaType.FULL

        raise ValueError(f"Unknown feature schema for keys: {feature_keys}")

    @staticmethod
    def convert_to_schema(
        features: Dict[str, float],
        target_schema: str | FeatureSchemaType,
        defaults: Dict[str, float] | None = None,
    ) -> Dict[str, float]:
        """Convert features to target schema with padding/truncation.
        
        Args:
            features: Source features.
            target_schema: Target schema type.
            defaults: Default values for missing features (default: 0.0).
        
        Returns:
            Features in target schema format.
        """
        if isinstance(target_schema, str):
            target_schema = FeatureSchemaType(target_schema)

        if defaults is None:
            defaults = {}

        if target_schema == FeatureSchemaType.ENGINEERED:
            target_keys = FeatureSchema.ENGINEERED_FEATURES
        else:
            target_keys = FeatureSchema.FULL_FEATURES

        result = {}
        for key in target_keys:
            result[key] = features.get(key, defaults.get(key, 0.0))

        return result

    @staticmethod
    def get_feature_list(schema_type: str | FeatureSchemaType) -> List[str]:
        """Get ordered list of features for schema.
        
        Args:
            schema_type: Schema type.
        
        Returns:
            List of feature names.
        """
        if isinstance(schema_type, str):
            schema_type = FeatureSchemaType(schema_type)

        if schema_type == FeatureSchemaType.ENGINEERED:
            return FeatureSchema.ENGINEERED_FEATURES.copy()
        else:
            return FeatureSchema.FULL_FEATURES.copy()

    @staticmethod
    def get_num_features(schema_type: str | FeatureSchemaType) -> int:
        """Get expected number of features for schema.
        
        Args:
            schema_type: Schema type.
        
        Returns:
            Number of features.
        """
        if isinstance(schema_type, str):
            schema_type = FeatureSchemaType(schema_type)

        if schema_type == FeatureSchemaType.ENGINEERED:
            return FeatureSchema.ENGINEERED_FEATURE_COUNT
        else:
            return FeatureSchema.FULL_FEATURE_COUNT


# Example usage:
if __name__ == "__main__":
    # Validate engineered features
    engineered = {
        "packet_size": 100.5,
        "frequency": 10.2,
        "time_window": 30.0,
    }
    
    try:
        FeatureSchema.validate(engineered, "engineered", strict=True)
        print("✓ Engineered features valid")
    except ValueError as e:
        print(f"✗ {e}")
    
    # Detect schema automatically
    detected = FeatureSchema.detect_schema(engineered)
    print(f"Detected schema: {detected.value}")
    
    # Get schema info
    info = FeatureSchema.get_schema_info("engineered")
    print(f"Schema info: {info}")
