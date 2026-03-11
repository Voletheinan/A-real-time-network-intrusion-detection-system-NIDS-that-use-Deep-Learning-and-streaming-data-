"""
Model Training Module
CNN-LSTM model architecture and training for Network Intrusion Detection
"""

import numpy as np
import pandas as pd
from typing import Tuple, Optional, Dict
import os

import tensorflow as tf
from tensorflow.keras.models import Model, Sequential
from tensorflow.keras.layers import (
    Input, Conv1D, MaxPooling1D, LSTM, Dense, Dropout, 
    BatchNormalization, Flatten, Bidirectional, GlobalAveragePooling1D
)
from tensorflow.keras.optimizers import Adam
from tensorflow.keras.callbacks import (
    EarlyStopping, ModelCheckpoint, ReduceLROnPlateau, TensorBoard
)
from tensorflow.keras.regularizers import l2

from .config import ModelConfig


class NIDSModel:
    """CNN-LSTM Model for Network Intrusion Detection System"""
    
    def __init__(self, config: Optional[ModelConfig] = None):
        """
        Initialize NIDS Model
        
        Args:
            config: Model configuration object
        """
        self.config = config or ModelConfig()
        self.model: Optional[Model] = None
        self.history = None
    
    def build_cnn_lstm_model(self) -> Model:
        """
        Build CNN-LSTM model architecture
        
        Returns:
            Compiled Keras model
        """
        inputs = Input(shape=self.config.input_shape)
        x = inputs
        
        # CNN layers
        for i, (filters, kernel_size) in enumerate(zip(
            self.config.cnn_filters, 
            self.config.cnn_kernel_sizes
        )):
            x = Conv1D(
                filters=filters,
                kernel_size=kernel_size,
                activation='relu',
                padding='same',
                kernel_regularizer=l2(self.config.l2_reg),
                name=f'conv1d_{i+1}'
            )(x)
            x = BatchNormalization(name=f'bn_conv_{i+1}')(x)
            
            # Add pooling if shape allows
            if x.shape[1] > 1:
                x = MaxPooling1D(pool_size=min(2, x.shape[1]), name=f'pool_{i+1}')(x)
        
        # LSTM layers
        for i, units in enumerate(self.config.lstm_units):
            return_sequences = i < len(self.config.lstm_units) - 1
            x = Bidirectional(
                LSTM(
                    units,
                    return_sequences=return_sequences,
                    dropout=self.config.lstm_dropout,
                    recurrent_dropout=self.config.lstm_recurrent_dropout,
                    kernel_regularizer=l2(self.config.l2_reg)
                ),
                name=f'bilstm_{i+1}'
            )(x)
            x = BatchNormalization(name=f'bn_lstm_{i+1}')(x)
        
        # Dense layers
        for i, units in enumerate(self.config.dense_units):
            x = Dense(
                units,
                activation='relu',
                kernel_regularizer=l2(self.config.l2_reg),
                name=f'dense_{i+1}'
            )(x)
            x = BatchNormalization(name=f'bn_dense_{i+1}')(x)
            x = Dropout(self.config.dense_dropout, name=f'dropout_{i+1}')(x)
        
        # Output layer
        outputs = Dense(
            self.config.num_classes,
            activation='softmax',
            name='output'
        )(x)
        
        model = Model(inputs=inputs, outputs=outputs, name='NIDS_CNN_LSTM')
        
        # Compile model
        model.compile(
            optimizer=Adam(learning_rate=self.config.learning_rate),
            loss='sparse_categorical_crossentropy',
            metrics=['accuracy']
        )
        
        self.model = model
        return model
    
    def get_callbacks(self, model_path: str) -> list:
        """
        Get training callbacks
        
        Args:
            model_path: Path to save best model
            
        Returns:
            List of Keras callbacks
        """
        callbacks = [
            EarlyStopping(
                monitor='val_loss',
                patience=self.config.early_stopping_patience,
                restore_best_weights=True,
                verbose=1
            ),
            ModelCheckpoint(
                model_path,
                monitor='val_loss',
                save_best_only=True,
                verbose=1
            ),
            ReduceLROnPlateau(
                monitor='val_loss',
                factor=self.config.reduce_lr_factor,
                patience=self.config.reduce_lr_patience,
                min_lr=self.config.min_lr,
                verbose=1
            )
        ]
        return callbacks
    
    def train(self, X_train: np.ndarray, y_train: np.ndarray,
              X_val: np.ndarray, y_val: np.ndarray,
              class_weights: Optional[Dict] = None) -> dict:
        """
        Train the model
        
        Args:
            X_train: Training features
            y_train: Training labels
            X_val: Validation features
            y_val: Validation labels
            class_weights: Optional class weights for imbalanced data
            
        Returns:
            Training history
        """
        if self.model is None:
            self.build_cnn_lstm_model()
        
        # Ensure save directory exists
        os.makedirs(os.path.dirname(self.config.model_save_path), exist_ok=True)
        
        # Reshape data for CNN-LSTM if needed
        if len(X_train.shape) == 2:
            X_train = X_train.reshape(X_train.shape[0], 1, X_train.shape[1])
            X_val = X_val.reshape(X_val.shape[0], 1, X_val.shape[1])
        
        print(f"Training data shape: {X_train.shape}")
        print(f"Validation data shape: {X_val.shape}")
        
        callbacks = self.get_callbacks(self.config.model_save_path)
        
        self.history = self.model.fit(
            X_train, y_train,
            validation_data=(X_val, y_val),
            batch_size=self.config.batch_size,
            epochs=self.config.epochs,
            callbacks=callbacks,
            class_weight=class_weights,
            verbose=1
        )
        
        return self.history.history
    
    def save_model(self, filepath: str) -> None:
        """Save model to file"""
        if self.model is None:
            raise ValueError("No model to save. Train or build a model first.")
        self.model.save(filepath)
        print(f"Model saved to {filepath}")
    
    def load_model(self, filepath: str) -> None:
        """Load model from file"""
        self.model = tf.keras.models.load_model(filepath)
        print(f"Model loaded from {filepath}")
    
    def summary(self) -> None:
        """Print model summary"""
        if self.model is None:
            self.build_cnn_lstm_model()
        self.model.summary()


def train_model(train_data_path: str, val_data_path: str,
                target_column: str = 'label',
                model_save_path: str = 'saved_model/nids_model.h5',
                config: Optional[ModelConfig] = None) -> Tuple[NIDSModel, dict]:
    """
    Main function to train NIDS model
    
    Args:
        train_data_path: Path to training data CSV
        val_data_path: Path to validation data CSV
        target_column: Name of target column
        model_save_path: Path to save trained model
        config: Model configuration
        
    Returns:
        Tuple of (trained model, training history)
    """
    # Load data
    print("Loading training data...")
    train_df = pd.read_csv(train_data_path)
    val_df = pd.read_csv(val_data_path)
    
    # Separate features and target
    X_train = train_df.drop(columns=[target_column]).values
    y_train = train_df[target_column].values
    X_val = val_df.drop(columns=[target_column]).values
    y_val = val_df[target_column].values
    
    # Update config
    if config is None:
        config = ModelConfig()
    
    config.input_shape = (1, X_train.shape[1])
    config.num_classes = len(np.unique(y_train))
    config.model_save_path = model_save_path
    
    # Create and train model
    nids_model = NIDSModel(config)
    nids_model.build_cnn_lstm_model()
    nids_model.summary()
    
    history = nids_model.train(X_train, y_train, X_val, y_val)
    
    # Save config
    config.save(os.path.join(os.path.dirname(model_save_path), 'model_config.json'))
    
    return nids_model, history


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) >= 3:
        train_model(
            train_data_path=sys.argv[1],
            val_data_path=sys.argv[2],
            model_save_path=sys.argv[3] if len(sys.argv) > 3 else 'saved_model/nids_model.h5'
        )
    else:
        print("Usage: python train_model.py <train_data.csv> <val_data.csv> [model_save_path]")
