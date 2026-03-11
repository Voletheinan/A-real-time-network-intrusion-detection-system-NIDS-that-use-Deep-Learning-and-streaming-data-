"""
Imbalanced Data Handling Module
Handles class imbalance using various techniques
"""

import pandas as pd
import numpy as np
from typing import Tuple, Optional, Dict
from collections import Counter
from sklearn.utils.class_weight import compute_class_weight
import joblib


class ImbalanceHandler:
    """Class for handling imbalanced datasets"""
    
    def __init__(self):
        """Initialize ImbalanceHandler"""
        self.class_weights: Optional[Dict[int, float]] = None
        self.original_distribution: Dict = {}
        self.resampled_distribution: Dict = {}
    
    def analyze_distribution(self, y: pd.Series) -> Dict:
        """
        Analyze class distribution
        
        Args:
            y: Target series
            
        Returns:
            Dictionary with class distribution info
        """
        distribution = Counter(y)
        total = len(y)
        
        analysis = {
            'counts': dict(distribution),
            'percentages': {k: v/total*100 for k, v in distribution.items()},
            'total_samples': total,
            'num_classes': len(distribution),
            'imbalance_ratio': max(distribution.values()) / min(distribution.values())
        }
        
        self.original_distribution = analysis
        
        print("Class Distribution Analysis:")
        print(f"  Total samples: {total}")
        print(f"  Number of classes: {analysis['num_classes']}")
        print(f"  Imbalance ratio: {analysis['imbalance_ratio']:.2f}")
        print("\n  Class counts:")
        for cls, count in distribution.most_common():
            print(f"    {cls}: {count} ({analysis['percentages'][cls]:.2f}%)")
        
        return analysis
    
    def compute_class_weights(self, y: pd.Series, strategy: str = 'balanced') -> Dict[int, float]:
        """
        Compute class weights for handling imbalance
        
        Args:
            y: Target series
            strategy: 'balanced' or 'sqrt_balanced'
            
        Returns:
            Dictionary mapping class to weight
        """
        classes = np.unique(y)
        
        if strategy == 'balanced':
            weights = compute_class_weight('balanced', classes=classes, y=y)
        elif strategy == 'sqrt_balanced':
            weights = compute_class_weight('balanced', classes=classes, y=y)
            weights = np.sqrt(weights)
        else:
            raise ValueError(f"Unknown strategy: {strategy}")
        
        self.class_weights = dict(zip(classes, weights))
        
        print(f"\nClass weights ({strategy}):")
        for cls, weight in self.class_weights.items():
            print(f"  Class {cls}: {weight:.4f}")
        
        return self.class_weights
    
    def random_oversample(self, X: pd.DataFrame, y: pd.Series, 
                          target_ratio: float = 1.0,
                          random_state: int = 42) -> Tuple[pd.DataFrame, pd.Series]:
        """
        Perform random oversampling on minority classes
        
        Args:
            X: Feature DataFrame
            y: Target series
            target_ratio: Ratio of minority to majority after sampling
            random_state: Random seed
            
        Returns:
            Tuple of (resampled X, resampled y)
        """
        np.random.seed(random_state)
        
        distribution = Counter(y)
        majority_count = max(distribution.values())
        target_count = int(majority_count * target_ratio)
        
        X_resampled = X.copy()
        y_resampled = y.copy()
        
        for cls, count in distribution.items():
            if count < target_count:
                # Get indices of this class
                cls_indices = y[y == cls].index
                # Calculate how many samples to add
                n_samples_to_add = target_count - count
                # Sample with replacement
                sampled_indices = np.random.choice(cls_indices, size=n_samples_to_add, replace=True)
                
                # Add to dataset
                X_resampled = pd.concat([X_resampled, X.loc[sampled_indices]])
                y_resampled = pd.concat([y_resampled, y.loc[sampled_indices]])
        
        # Reset indices
        X_resampled = X_resampled.reset_index(drop=True)
        y_resampled = y_resampled.reset_index(drop=True)
        
        self.resampled_distribution = dict(Counter(y_resampled))
        print(f"\nAfter oversampling: {len(y_resampled)} samples")
        
        return X_resampled, y_resampled
    
    def random_undersample(self, X: pd.DataFrame, y: pd.Series,
                           target_ratio: float = 1.0,
                           random_state: int = 42) -> Tuple[pd.DataFrame, pd.Series]:
        """
        Perform random undersampling on majority classes
        
        Args:
            X: Feature DataFrame
            y: Target series
            target_ratio: Ratio of majority to minority after sampling
            random_state: Random seed
            
        Returns:
            Tuple of (resampled X, resampled y)
        """
        np.random.seed(random_state)
        
        distribution = Counter(y)
        minority_count = min(distribution.values())
        target_count = int(minority_count * target_ratio)
        
        sampled_indices = []
        
        for cls, count in distribution.items():
            cls_indices = y[y == cls].index.tolist()
            if count > target_count:
                sampled = np.random.choice(cls_indices, size=target_count, replace=False)
            else:
                sampled = cls_indices
            sampled_indices.extend(sampled)
        
        X_resampled = X.loc[sampled_indices].reset_index(drop=True)
        y_resampled = y.loc[sampled_indices].reset_index(drop=True)
        
        self.resampled_distribution = dict(Counter(y_resampled))
        print(f"\nAfter undersampling: {len(y_resampled)} samples")
        
        return X_resampled, y_resampled
    
    def save_class_weights(self, filepath: str) -> None:
        """Save computed class weights to file"""
        if self.class_weights is None:
            raise ValueError("No class weights computed. Call compute_class_weights first.")
        
        joblib.dump(self.class_weights, filepath)
        print(f"Class weights saved to {filepath}")
    
    def load_class_weights(self, filepath: str) -> Dict[int, float]:
        """Load class weights from file"""
        self.class_weights = joblib.load(filepath)
        print(f"Class weights loaded from {filepath}")
        return self.class_weights
    
    def get_sample_weights(self, y: pd.Series) -> np.ndarray:
        """
        Get sample weights based on class weights
        
        Args:
            y: Target series
            
        Returns:
            Array of sample weights
        """
        if self.class_weights is None:
            raise ValueError("No class weights computed. Call compute_class_weights first.")
        
        return np.array([self.class_weights[cls] for cls in y])


def handle_imbalance(X: pd.DataFrame, y: pd.Series, 
                     method: str = 'class_weights') -> Tuple[pd.DataFrame, pd.Series, dict]:
    """
    Handle class imbalance using specified method
    
    Args:
        X: Feature DataFrame
        y: Target series
        method: 'class_weights', 'oversample', or 'undersample'
        
    Returns:
        Tuple of (X, y, info_dict)
    """
    handler = ImbalanceHandler()
    handler.analyze_distribution(y)
    
    if method == 'class_weights':
        weights = handler.compute_class_weights(y)
        return X, y, {'class_weights': weights}
    elif method == 'oversample':
        X_res, y_res = handler.random_oversample(X, y)
        return X_res, y_res, {'resampled': True}
    elif method == 'undersample':
        X_res, y_res = handler.random_undersample(X, y)
        return X_res, y_res, {'resampled': True}
    else:
        raise ValueError(f"Unknown method: {method}")


if __name__ == "__main__":
    print("Imbalanced Data Handling Module")
    print("Usage: Import and use ImbalanceHandler class")
