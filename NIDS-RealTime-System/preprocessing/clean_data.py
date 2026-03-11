"""
Data Cleaning Module
Handles missing values, duplicates, and data type conversions
"""

import pandas as pd
import numpy as np
from typing import List, Optional


class DataCleaner:
    """Class for cleaning raw network traffic data"""
    
    def __init__(self, df: pd.DataFrame):
        """
        Initialize DataCleaner with a DataFrame
        
        Args:
            df: Raw DataFrame to clean
        """
        self.df = df.copy()
        self.cleaning_report = {}
    
    def remove_duplicates(self) -> 'DataCleaner':
        """Remove duplicate rows from the dataset"""
        initial_rows = len(self.df)
        self.df = self.df.drop_duplicates()
        removed = initial_rows - len(self.df)
        self.cleaning_report['duplicates_removed'] = removed
        print(f"Removed {removed} duplicate rows")
        return self
    
    def handle_missing_values(self, strategy: str = 'drop', fill_value: Optional[float] = None) -> 'DataCleaner':
        """
        Handle missing values in the dataset
        
        Args:
            strategy: 'drop', 'mean', 'median', 'mode', or 'fill'
            fill_value: Value to fill if strategy is 'fill'
        """
        missing_before = self.df.isnull().sum().sum()
        
        if strategy == 'drop':
            self.df = self.df.dropna()
        elif strategy == 'mean':
            self.df = self.df.fillna(self.df.mean(numeric_only=True))
        elif strategy == 'median':
            self.df = self.df.fillna(self.df.median(numeric_only=True))
        elif strategy == 'mode':
            self.df = self.df.fillna(self.df.mode().iloc[0])
        elif strategy == 'fill' and fill_value is not None:
            self.df = self.df.fillna(fill_value)
        
        self.cleaning_report['missing_handled'] = missing_before
        print(f"Handled {missing_before} missing values using '{strategy}' strategy")
        return self
    
    def remove_infinite_values(self) -> 'DataCleaner':
        """Replace infinite values with NaN and then handle them"""
        numeric_cols = self.df.select_dtypes(include=[np.number]).columns
        inf_count = np.isinf(self.df[numeric_cols]).sum().sum()
        
        self.df[numeric_cols] = self.df[numeric_cols].replace([np.inf, -np.inf], np.nan)
        self.cleaning_report['infinite_replaced'] = inf_count
        print(f"Replaced {inf_count} infinite values")
        return self
    
    def convert_dtypes(self, column_types: dict) -> 'DataCleaner':
        """
        Convert columns to specified data types
        
        Args:
            column_types: Dictionary mapping column names to target types
        """
        for col, dtype in column_types.items():
            if col in self.df.columns:
                try:
                    self.df[col] = self.df[col].astype(dtype)
                except Exception as e:
                    print(f"Warning: Could not convert {col} to {dtype}: {e}")
        return self
    
    def remove_columns(self, columns: List[str]) -> 'DataCleaner':
        """
        Remove specified columns from the dataset
        
        Args:
            columns: List of column names to remove
        """
        cols_to_remove = [col for col in columns if col in self.df.columns]
        self.df = self.df.drop(columns=cols_to_remove)
        self.cleaning_report['columns_removed'] = cols_to_remove
        print(f"Removed columns: {cols_to_remove}")
        return self
    
    def get_cleaned_data(self) -> pd.DataFrame:
        """Return the cleaned DataFrame"""
        return self.df
    
    def get_report(self) -> dict:
        """Return the cleaning report"""
        return self.cleaning_report


def clean_luflow_data(filepath: str, output_path: str) -> pd.DataFrame:
    """
    Main function to clean LuFlow dataset
    
    Args:
        filepath: Path to raw data file
        output_path: Path to save cleaned data
        
    Returns:
        Cleaned DataFrame
    """
    print(f"Loading data from {filepath}...")
    df = pd.read_csv(filepath)
    
    cleaner = DataCleaner(df)
    cleaned_df = (cleaner
                  .remove_duplicates()
                  .remove_infinite_values()
                  .handle_missing_values(strategy='median')
                  .get_cleaned_data())
    
    cleaned_df.to_csv(output_path, index=False)
    print(f"Cleaned data saved to {output_path}")
    
    return cleaned_df


if __name__ == "__main__":
    # Example usage
    import sys
    if len(sys.argv) >= 3:
        clean_luflow_data(sys.argv[1], sys.argv[2])
    else:
        print("Usage: python clean_data.py <input_path> <output_path>")
