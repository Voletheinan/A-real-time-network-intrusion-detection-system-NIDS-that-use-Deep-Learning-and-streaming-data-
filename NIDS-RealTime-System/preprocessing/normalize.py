"""
Data Normalization Module
Handles feature scaling and normalization
"""

import pandas as pd
import numpy as np
from sklearn.preprocessing import StandardScaler, MinMaxScaler, RobustScaler
from typing import List, Optional, Union
import joblib


class DataNormalizer:
    """Class for normalizing/scaling numerical features"""
    
    def __init__(self, method: str = 'standard'):
        """
        Initialize DataNormalizer
        
        Args:
            method: Scaling method - 'standard', 'minmax', or 'robust'
        """
        self.method = method
        self.scaler = self._get_scaler(method)
        self.feature_names: List[str] = []
        self.statistics: dict = {}
    
    def _get_scaler(self, method: str) -> Union[StandardScaler, MinMaxScaler, RobustScaler]:
        """Get the appropriate scaler based on method"""
        scalers = {
            'standard': StandardScaler(),
            'minmax': MinMaxScaler(),
            'robust': RobustScaler()
        }
        if method not in scalers:
            raise ValueError(f"Method must be one of {list(scalers.keys())}")
        return scalers[method]
    
    def fit(self, df: pd.DataFrame, columns: Optional[List[str]] = None) -> 'DataNormalizer':
        """
        Fit the scaler on the data
        
        Args:
            df: DataFrame to fit on
            columns: Specific columns to normalize (None = all numeric)
        """
        if columns is None:
            columns = df.select_dtypes(include=[np.number]).columns.tolist()
        
        self.feature_names = columns
        self.scaler.fit(df[columns])
        
        # Store statistics
        if self.method == 'standard':
            self.statistics = {
                'mean': dict(zip(columns, self.scaler.mean_)),
                'std': dict(zip(columns, self.scaler.scale_))
            }
        elif self.method == 'minmax':
            self.statistics = {
                'min': dict(zip(columns, self.scaler.data_min_)),
                'max': dict(zip(columns, self.scaler.data_max_))
            }
        
        print(f"Fitted {self.method} scaler on {len(columns)} features")
        return self
    
    def transform(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Transform the data using fitted scaler
        
        Args:
            df: DataFrame to transform
            
        Returns:
            Transformed DataFrame
        """
        df_scaled = df.copy()
        available_cols = [col for col in self.feature_names if col in df.columns]
        
        if available_cols:
            df_scaled[available_cols] = self.scaler.transform(df[available_cols])
        
        return df_scaled
    
    def fit_transform(self, df: pd.DataFrame, columns: Optional[List[str]] = None) -> pd.DataFrame:
        """
        Fit and transform in one step
        
        Args:
            df: DataFrame to fit and transform
            columns: Specific columns to normalize
            
        Returns:
            Transformed DataFrame
        """
        self.fit(df, columns)
        return self.transform(df)
    
    def inverse_transform(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Inverse transform scaled data back to original scale
        
        Args:
            df: Scaled DataFrame
            
        Returns:
            DataFrame with original scale
        """
        df_original = df.copy()
        available_cols = [col for col in self.feature_names if col in df.columns]
        
        if available_cols:
            df_original[available_cols] = self.scaler.inverse_transform(df[available_cols])
        
        return df_original
    
    def save_scaler(self, filepath: str) -> None:
        """
        Save the fitted scaler to file
        
        Args:
            filepath: Path to save scaler
        """
        joblib.dump({
            'scaler': self.scaler,
            'method': self.method,
            'feature_names': self.feature_names,
            'statistics': self.statistics
        }, filepath)
        print(f"Scaler saved to {filepath}")
    
    def load_scaler(self, filepath: str) -> 'DataNormalizer':
        """
        Load a fitted scaler from file
        
        Args:
            filepath: Path to load scaler from
        """
        data = joblib.load(filepath)
        self.scaler = data['scaler']
        self.method = data['method']
        self.feature_names = data['feature_names']
        self.statistics = data['statistics']
        print(f"Scaler loaded from {filepath}")
        return self
    
    def get_statistics(self) -> dict:
        """Return scaling statistics"""
        return self.statistics


def normalize_features(df: pd.DataFrame, method: str = 'standard',
                       exclude_columns: Optional[List[str]] = None) -> tuple:
    """
    Normalize all numeric features in DataFrame
    
    Args:
        df: DataFrame to normalize
        method: Scaling method
        exclude_columns: Columns to exclude from normalization
        
    Returns:
        Tuple of (normalized DataFrame, fitted normalizer)
    """
    exclude_columns = exclude_columns or []
    
    # Get numeric columns excluding specified ones
    numeric_cols = df.select_dtypes(include=[np.number]).columns.tolist()
    cols_to_normalize = [col for col in numeric_cols if col not in exclude_columns]
    
    normalizer = DataNormalizer(method=method)
    df_normalized = normalizer.fit_transform(df, columns=cols_to_normalize)
    
    return df_normalized, normalizer


if __name__ == "__main__":
    print("Data Normalization Module")
    print("Usage: Import and use DataNormalizer class")
