"""
Model Prediction Module
Real-time prediction for Network Intrusion Detection
"""

import numpy as np
import pandas as pd
from typing import Dict, List, Optional, Union, Tuple
import json
import os

import tensorflow as tf
import joblib


class NIDSPredictor:
    """Class for making predictions with trained NIDS model"""
    
    def __init__(self, model_path: str, scaler_path: Optional[str] = None,
                 encoder_path: Optional[str] = None):
        """
        Initialize NIDS Predictor
        
        Args:
            model_path: Path to trained model (.h5 or .keras)
            scaler_path: Path to fitted scaler
            encoder_path: Path to fitted label encoder
        """
        self.model = None
        self.scaler = None
        self.label_encoder = None
        self.class_names = None
        self.feature_names = None
        
        self._load_model(model_path)
        
        if scaler_path:
            self._load_scaler(scaler_path)
        if encoder_path:
            self._load_encoder(encoder_path)
    
    def _load_model(self, model_path: str) -> None:
        """Load trained model"""
        print(f"Loading model from {model_path}...")
        self.model = tf.keras.models.load_model(model_path)
        print("Model loaded successfully")
    
    def _load_scaler(self, scaler_path: str) -> None:
        """Load fitted scaler"""
        print(f"Loading scaler from {scaler_path}...")
        scaler_data = joblib.load(scaler_path)
        if isinstance(scaler_data, dict):
            self.scaler = scaler_data.get('scaler')
            self.feature_names = scaler_data.get('feature_names', [])
        else:
            self.scaler = scaler_data
        print("Scaler loaded successfully")
    
    def _load_encoder(self, encoder_path: str) -> None:
        """Load fitted label encoder"""
        print(f"Loading label encoder from {encoder_path}...")
        self.label_encoder = joblib.load(encoder_path)
        if hasattr(self.label_encoder, 'classes_'):
            self.class_names = list(self.label_encoder.classes_)
            print(f"Classes: {self.class_names}")
        print("Label encoder loaded successfully")
    
    def preprocess(self, data: Union[np.ndarray, pd.DataFrame, dict]) -> np.ndarray:
        """
        Preprocess input data for prediction
        
        Args:
            data: Input data (array, DataFrame, or dict)
            
        Returns:
            Preprocessed numpy array ready for prediction
        """
        # Convert dict to DataFrame
        if isinstance(data, dict):
            data = pd.DataFrame([data])
        
        # Convert DataFrame to numpy
        if isinstance(data, pd.DataFrame):
            data = data.values
        
        # Apply scaling if available
        if self.scaler is not None:
            data = self.scaler.transform(data)
        
        # Reshape for CNN-LSTM (samples, timesteps, features).
        # Auto-detect the expected layout from model input shape when available.
        if len(data.shape) == 2:
            input_shape = getattr(self.model, 'input_shape', None)
            if isinstance(input_shape, list):
                input_shape = input_shape[0]

            if isinstance(input_shape, tuple) and len(input_shape) == 3:
                expected_timesteps = input_shape[1]
                expected_features = input_shape[2]
                n_features = data.shape[1]

                if expected_timesteps == n_features and expected_features == 1:
                    data = data.reshape(data.shape[0], n_features, 1)
                elif expected_timesteps == 1 and expected_features == n_features:
                    data = data.reshape(data.shape[0], 1, n_features)
                else:
                    # Fallback to legacy behavior when shape is dynamic/unknown.
                    data = data.reshape(data.shape[0], 1, n_features)
            else:
                data = data.reshape(data.shape[0], 1, data.shape[1])
        
        return data
    
    def predict(self, data: Union[np.ndarray, pd.DataFrame, dict]) -> Dict:
        """
        Make prediction on input data
        
        Args:
            data: Input data
            
        Returns:
            Dictionary with prediction results
        """
        # Preprocess
        processed_data = self.preprocess(data)
        
        # Get predictions
        probabilities = self.model.predict(processed_data, verbose=0)
        predicted_classes = np.argmax(probabilities, axis=1)
        confidence = np.max(probabilities, axis=1)
        
        # Build results
        results = []
        for i in range(len(predicted_classes)):
            pred_class = int(predicted_classes[i])
            result = {
                'predicted_class': pred_class,
                'class_name': self.class_names[pred_class] if self.class_names else str(pred_class),
                'confidence': float(confidence[i]),
                'probabilities': {
                    self.class_names[j] if self.class_names else str(j): float(probabilities[i][j])
                    for j in range(len(probabilities[i]))
                },
                'is_attack': pred_class != 0  # Assuming class 0 is normal
            }
            results.append(result)
        
        return results if len(results) > 1 else results[0]
    
    def predict_batch(self, data: Union[np.ndarray, pd.DataFrame],
                      batch_size: int = 64) -> List[Dict]:
        """
        Make predictions on large batch of data
        
        Args:
            data: Input data batch
            batch_size: Batch size for processing
            
        Returns:
            List of prediction results
        """
        if isinstance(data, pd.DataFrame):
            data = data.values
        
        all_results = []
        num_samples = len(data)
        
        for start_idx in range(0, num_samples, batch_size):
            end_idx = min(start_idx + batch_size, num_samples)
            batch_data = data[start_idx:end_idx]
            
            batch_results = self.predict(batch_data)
            if isinstance(batch_results, dict):
                batch_results = [batch_results]
            
            all_results.extend(batch_results)
        
        return all_results
    
    def predict_stream(self, data: dict) -> Dict:
        """
        Make real-time prediction on streaming data
        
        Args:
            data: Single data point as dictionary
            
        Returns:
            Prediction result with alert info
        """
        result = self.predict(data)
        
        # Add alert information for streaming
        result['alert'] = {
            'level': self._get_alert_level(result['confidence'], result['is_attack']),
            'message': self._generate_alert_message(result),
            'timestamp': pd.Timestamp.now().isoformat()
        }
        
        return result
    
    def _get_alert_level(self, confidence: float, is_attack: bool) -> str:
        """Determine alert level based on prediction"""
        if not is_attack:
            return 'normal'
        
        if confidence >= 0.9:
            return 'critical'
        elif confidence >= 0.7:
            return 'high'
        elif confidence >= 0.5:
            return 'medium'
        else:
            return 'low'
    
    def _generate_alert_message(self, result: Dict) -> str:
        """Generate alert message"""
        if not result['is_attack']:
            return "Normal traffic detected"
        
        return f"⚠️ ATTACK DETECTED: {result['class_name']} (Confidence: {result['confidence']:.2%})"


def predict(model_path: str, data_path: str,
            scaler_path: Optional[str] = None,
            encoder_path: Optional[str] = None,
            output_path: Optional[str] = None) -> List[Dict]:
    """
    Main function for batch prediction
    
    Args:
        model_path: Path to trained model
        data_path: Path to data CSV
        scaler_path: Path to scaler
        encoder_path: Path to label encoder
        output_path: Optional path to save predictions
        
    Returns:
        List of prediction results
    """
    # Load predictor
    predictor = NIDSPredictor(model_path, scaler_path, encoder_path)
    
    # Load data
    print(f"Loading data from {data_path}...")
    df = pd.read_csv(data_path)
    
    # Make predictions
    print("Making predictions...")
    results = predictor.predict_batch(df)
    
    # Save results
    if output_path:
        results_df = pd.DataFrame(results)
        results_df.to_csv(output_path, index=False)
        print(f"Predictions saved to {output_path}")
    
    # Summary
    num_attacks = sum(1 for r in results if r['is_attack'])
    print(f"\nPrediction Summary:")
    print(f"  Total samples: {len(results)}")
    print(f"  Attacks detected: {num_attacks}")
    print(f"  Normal traffic: {len(results) - num_attacks}")
    
    return results


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) >= 3:
        predict(
            model_path=sys.argv[1],
            data_path=sys.argv[2],
            scaler_path=sys.argv[3] if len(sys.argv) > 3 else None,
            encoder_path=sys.argv[4] if len(sys.argv) > 4 else None
        )
    else:
        print("Usage: python predict.py <model_path> <data.csv> [scaler_path] [encoder_path]")
