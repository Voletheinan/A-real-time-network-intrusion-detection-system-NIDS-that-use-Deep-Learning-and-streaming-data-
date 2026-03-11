"""
Feature Encoding Module
Handles categorical encoding and feature transformation
"""

import pandas as pd
import numpy as np
from sklearn.preprocessing import LabelEncoder, OneHotEncoder
from typing import List, Dict, Optional, Tuple
import joblib


class FeatureEncoder:
    """Class for encoding categorical features in network traffic data"""
    
    def __init__(self):
        """Initialize FeatureEncoder"""
        self.label_encoders: Dict[str, LabelEncoder] = {}
        self.onehot_encoder: Optional[OneHotEncoder] = None
        self.categorical_columns: List[str] = []
        self.encoding_mapping: Dict[str, dict] = {}
    
    def fit_label_encode(self, df: pd.DataFrame, columns: List[str]) -> 'FeatureEncoder':
        """
        Fit label encoders on specified columns
        
        Args:
            df: DataFrame containing the data
            columns: List of columns to label encode
        """
        for col in columns:
            if col in df.columns:
                le = LabelEncoder()
                le.fit(df[col].astype(str))
                self.label_encoders[col] = le
                self.encoding_mapping[col] = dict(zip(le.classes_, le.transform(le.classes_)))
                print(f"Fitted label encoder for '{col}' with {len(le.classes_)} classes")
        return self
    
    def transform_label_encode(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Transform columns using fitted label encoders
        
        Args:
            df: DataFrame to transform
            
        Returns:
            Transformed DataFrame
        """
        df_encoded = df.copy()
        for col, le in self.label_encoders.items():
            if col in df_encoded.columns:
                # Handle unseen labels
                df_encoded[col] = df_encoded[col].astype(str).apply(
                    lambda x: le.transform([x])[0] if x in le.classes_ else -1
                )
        return df_encoded
    
    def fit_transform_label_encode(self, df: pd.DataFrame, columns: List[str]) -> pd.DataFrame:
        """
        Fit and transform label encoding in one step
        
        Args:
            df: DataFrame to encode
            columns: Columns to encode
            
        Returns:
            Encoded DataFrame
        """
        self.fit_label_encode(df, columns)
        return self.transform_label_encode(df)
    
    def encode_target(self, df: pd.DataFrame, target_column: str) -> Tuple[pd.DataFrame, LabelEncoder]:
        """
        Encode the target column (attack labels)
        
        Args:
            df: DataFrame containing target
            target_column: Name of target column
            
        Returns:
            Tuple of (DataFrame with encoded target, fitted LabelEncoder)
        """
        df_encoded = df.copy()
        le = LabelEncoder()
        df_encoded[target_column] = le.fit_transform(df[target_column].astype(str))
        
        # Store mapping
        self.encoding_mapping[target_column] = dict(zip(le.classes_, le.transform(le.classes_)))
        self.label_encoders[target_column] = le
        
        print(f"Target classes: {list(le.classes_)}")
        return df_encoded, le
    
    def save_encoders(self, filepath: str) -> None:
        """
        Save all encoders to file
        
        Args:
            filepath: Path to save encoders
        """
        joblib.dump({
            'label_encoders': self.label_encoders,
            'encoding_mapping': self.encoding_mapping
        }, filepath)
        print(f"Encoders saved to {filepath}")
    
    def load_encoders(self, filepath: str) -> 'FeatureEncoder':
        """
        Load encoders from file
        
        Args:
            filepath: Path to load encoders from
        """
        data = joblib.load(filepath)
        self.label_encoders = data['label_encoders']
        self.encoding_mapping = data['encoding_mapping']
        print(f"Encoders loaded from {filepath}")
        return self
    
    def get_encoding_mapping(self) -> Dict[str, dict]:
        """Return the encoding mapping dictionary"""
        return self.encoding_mapping
    
    def inverse_transform(self, df: pd.DataFrame, columns: Optional[List[str]] = None) -> pd.DataFrame:
        """
        Inverse transform encoded columns back to original values
        
        Args:
            df: DataFrame with encoded values
            columns: Specific columns to inverse transform (None = all)
            
        Returns:
            DataFrame with original values
        """
        df_decoded = df.copy()
        cols_to_decode = columns if columns else list(self.label_encoders.keys())
        
        for col in cols_to_decode:
            if col in df_decoded.columns and col in self.label_encoders:
                le = self.label_encoders[col]
                df_decoded[col] = df_decoded[col].apply(
                    lambda x: le.inverse_transform([int(x)])[0] if x >= 0 else 'Unknown'
                )
        return df_decoded


def encode_luflow_features(df: pd.DataFrame, categorical_cols: List[str], 
                           target_col: str) -> Tuple[pd.DataFrame, FeatureEncoder]:
    """
    Encode all features in LuFlow dataset
    
    Args:
        df: Raw DataFrame
        categorical_cols: List of categorical column names
        target_col: Name of target column
        
    Returns:
        Tuple of (encoded DataFrame, fitted encoder)
    """
    encoder = FeatureEncoder()
    
    # Encode categorical features
    df_encoded = encoder.fit_transform_label_encode(df, categorical_cols)
    
    # Encode target
    df_encoded, _ = encoder.encode_target(df_encoded, target_col)
    
    return df_encoded, encoder


if __name__ == "__main__":
    # Example usage
    print("Feature Encoding Module")
    print("Usage: Import and use FeatureEncoder class")
