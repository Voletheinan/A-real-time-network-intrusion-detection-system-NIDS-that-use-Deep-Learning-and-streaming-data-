"""
Model Module for Network Intrusion Detection System
Contains CNN-LSTM model architecture, training, evaluation, and prediction
"""

from .config import ModelConfig
from .train_model import NIDSModel, train_model
from .evaluate_model import ModelEvaluator, evaluate_model
from .predict import NIDSPredictor, predict

__all__ = [
    'ModelConfig', 
    'NIDSModel', 'train_model',
    'ModelEvaluator', 'evaluate_model',
    'NIDSPredictor', 'predict'
]
