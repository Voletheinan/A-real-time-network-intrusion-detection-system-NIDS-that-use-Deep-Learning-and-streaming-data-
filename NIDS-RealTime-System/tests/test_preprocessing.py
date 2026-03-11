"""
Tests for preprocessing module
"""

import pytest
import pandas as pd
import numpy as np
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from preprocessing.clean_data import DataCleaner
from preprocessing.encode_features import FeatureEncoder
from preprocessing.normalize import DataNormalizer
from preprocessing.imbalance_handling import ImbalanceHandler


class TestDataCleaner:
    """Tests for DataCleaner class"""
    
    @pytest.fixture
    def sample_df(self):
        """Create sample DataFrame for testing"""
        return pd.DataFrame({
            'col1': [1, 2, 2, 3, np.nan],
            'col2': ['a', 'b', 'b', 'c', 'a'],
            'col3': [1.0, np.inf, 3.0, -np.inf, 5.0]
        })
    
    def test_remove_duplicates(self, sample_df):
        """Test duplicate removal"""
        cleaner = DataCleaner(sample_df)
        cleaner.remove_duplicates()
        result = cleaner.get_cleaned_data()
        
        # Row with col1=2, col2='b' appears twice
        assert len(result) == 4
        assert cleaner.cleaning_report['duplicates_removed'] == 1
    
    def test_handle_missing_values_drop(self, sample_df):
        """Test missing value handling with drop strategy"""
        cleaner = DataCleaner(sample_df)
        cleaner.handle_missing_values(strategy='drop')
        result = cleaner.get_cleaned_data()
        
        assert result['col1'].isnull().sum() == 0
    
    def test_remove_infinite_values(self, sample_df):
        """Test infinite value removal"""
        cleaner = DataCleaner(sample_df)
        cleaner.remove_infinite_values()
        result = cleaner.get_cleaned_data()
        
        assert not np.isinf(result['col3']).any()


class TestFeatureEncoder:
    """Tests for FeatureEncoder class"""
    
    @pytest.fixture
    def sample_df(self):
        """Create sample DataFrame for testing"""
        return pd.DataFrame({
            'category': ['cat', 'dog', 'bird', 'cat', 'dog'],
            'label': ['normal', 'attack', 'normal', 'attack', 'normal']
        })
    
    def test_label_encode(self, sample_df):
        """Test label encoding"""
        encoder = FeatureEncoder()
        encoded_df = encoder.fit_transform_label_encode(sample_df, ['category'])
        
        assert encoded_df['category'].dtype in [np.int32, np.int64]
        assert len(encoder.label_encoders) == 1
    
    def test_encode_target(self, sample_df):
        """Test target encoding"""
        encoder = FeatureEncoder()
        encoded_df, le = encoder.encode_target(sample_df, 'label')
        
        assert 'label' in encoder.encoding_mapping
        assert len(le.classes_) == 2


class TestDataNormalizer:
    """Tests for DataNormalizer class"""
    
    @pytest.fixture
    def sample_df(self):
        """Create sample DataFrame for testing"""
        return pd.DataFrame({
            'feature1': [1, 2, 3, 4, 5],
            'feature2': [10, 20, 30, 40, 50]
        })
    
    def test_standard_scaling(self, sample_df):
        """Test standard scaling"""
        normalizer = DataNormalizer(method='standard')
        scaled_df = normalizer.fit_transform(sample_df)
        
        # Mean should be close to 0, std close to 1
        assert abs(scaled_df['feature1'].mean()) < 1e-10
        assert abs(scaled_df['feature1'].std() - 1) < 0.1
    
    def test_minmax_scaling(self, sample_df):
        """Test min-max scaling"""
        normalizer = DataNormalizer(method='minmax')
        scaled_df = normalizer.fit_transform(sample_df)
        
        # Values should be between 0 and 1
        assert scaled_df['feature1'].min() >= 0
        assert scaled_df['feature1'].max() <= 1


class TestImbalanceHandler:
    """Tests for ImbalanceHandler class"""
    
    @pytest.fixture
    def imbalanced_data(self):
        """Create imbalanced dataset"""
        X = pd.DataFrame({
            'feature1': list(range(110)),
            'feature2': list(range(110))
        })
        y = pd.Series([0] * 100 + [1] * 10)  # 10:1 imbalance ratio
        return X, y
    
    def test_analyze_distribution(self, imbalanced_data):
        """Test distribution analysis"""
        X, y = imbalanced_data
        handler = ImbalanceHandler()
        analysis = handler.analyze_distribution(y)
        
        assert analysis['imbalance_ratio'] == 10.0
        assert analysis['num_classes'] == 2
    
    def test_compute_class_weights(self, imbalanced_data):
        """Test class weight computation"""
        X, y = imbalanced_data
        handler = ImbalanceHandler()
        weights = handler.compute_class_weights(y)
        
        # Minority class should have higher weight
        assert weights[1] > weights[0]


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
