"""
Model Configuration
Contains hyperparameters and model settings
"""

from dataclasses import dataclass
from typing import List, Tuple, Optional
import json
import os


@dataclass
class ModelConfig:
    """Configuration class for NIDS CNN-LSTM model"""
    
    # Model architecture
    input_shape: Tuple[int, int] = (1, 76)  # (timesteps, features)
    num_classes: int = 5  # Number of attack classes + normal
    
    # CNN parameters
    cnn_filters: List[int] = None
    cnn_kernel_sizes: List[int] = None
    cnn_pool_sizes: List[int] = None
    
    # LSTM parameters
    lstm_units: List[int] = None
    lstm_dropout: float = 0.3
    lstm_recurrent_dropout: float = 0.2
    
    # Dense layers
    dense_units: List[int] = None
    dense_dropout: float = 0.5
    
    # Training parameters
    batch_size: int = 64
    epochs: int = 100
    learning_rate: float = 0.001
    early_stopping_patience: int = 10
    reduce_lr_patience: int = 5
    reduce_lr_factor: float = 0.5
    min_lr: float = 1e-7
    
    # Regularization
    l2_reg: float = 0.001
    
    # Paths
    model_save_path: str = "saved_model/nids_model.h5"
    scaler_path: str = "saved_model/scaler.joblib"
    encoder_path: str = "saved_model/label_encoder.joblib"
    
    def __post_init__(self):
        """Set default values for mutable default arguments"""
        if self.cnn_filters is None:
            self.cnn_filters = [64, 128, 256]
        if self.cnn_kernel_sizes is None:
            self.cnn_kernel_sizes = [3, 3, 3]
        if self.cnn_pool_sizes is None:
            self.cnn_pool_sizes = [2, 2, 2]
        if self.lstm_units is None:
            self.lstm_units = [128, 64]
        if self.dense_units is None:
            self.dense_units = [256, 128]
    
    def to_dict(self) -> dict:
        """Convert config to dictionary"""
        return {
            'input_shape': self.input_shape,
            'num_classes': self.num_classes,
            'cnn_filters': self.cnn_filters,
            'cnn_kernel_sizes': self.cnn_kernel_sizes,
            'cnn_pool_sizes': self.cnn_pool_sizes,
            'lstm_units': self.lstm_units,
            'lstm_dropout': self.lstm_dropout,
            'lstm_recurrent_dropout': self.lstm_recurrent_dropout,
            'dense_units': self.dense_units,
            'dense_dropout': self.dense_dropout,
            'batch_size': self.batch_size,
            'epochs': self.epochs,
            'learning_rate': self.learning_rate,
            'early_stopping_patience': self.early_stopping_patience,
            'l2_reg': self.l2_reg
        }
    
    def save(self, filepath: str) -> None:
        """Save configuration to JSON file"""
        os.makedirs(os.path.dirname(filepath), exist_ok=True)
        with open(filepath, 'w') as f:
            json.dump(self.to_dict(), f, indent=2)
        print(f"Config saved to {filepath}")
    
    @classmethod
    def load(cls, filepath: str) -> 'ModelConfig':
        """Load configuration from JSON file"""
        with open(filepath, 'r') as f:
            config_dict = json.load(f)
        
        # Convert lists back to tuples where needed
        if 'input_shape' in config_dict:
            config_dict['input_shape'] = tuple(config_dict['input_shape'])
        
        return cls(**config_dict)


# Default configurations for different scenarios
DEFAULT_CONFIG = ModelConfig()

LIGHTWEIGHT_CONFIG = ModelConfig(
    cnn_filters=[32, 64],
    lstm_units=[64],
    dense_units=[128],
    batch_size=128,
    epochs=50
)

HEAVY_CONFIG = ModelConfig(
    cnn_filters=[64, 128, 256, 512],
    lstm_units=[256, 128],
    dense_units=[512, 256, 128],
    batch_size=32,
    epochs=200
)


if __name__ == "__main__":
    # Print default configuration
    config = ModelConfig()
    print("Default Model Configuration:")
    for key, value in config.to_dict().items():
        print(f"  {key}: {value}")
