"""
Tests for model module
"""

import pytest
import numpy as np
import tempfile
import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from model.config import ModelConfig, DEFAULT_CONFIG, LIGHTWEIGHT_CONFIG


class TestModelConfig:
    """Tests for ModelConfig class"""
    
    def test_default_config(self):
        """Test default configuration values"""
        config = ModelConfig()
        
        assert config.batch_size == 64
        assert config.epochs == 100
        assert config.learning_rate == 0.001
        assert len(config.cnn_filters) == 3
        assert len(config.lstm_units) == 2
    
    def test_custom_config(self):
        """Test custom configuration"""
        config = ModelConfig(
            batch_size=128,
            epochs=50,
            cnn_filters=[32, 64]
        )
        
        assert config.batch_size == 128
        assert config.epochs == 50
        assert config.cnn_filters == [32, 64]
    
    def test_config_to_dict(self):
        """Test config to dictionary conversion"""
        config = ModelConfig()
        config_dict = config.to_dict()
        
        assert isinstance(config_dict, dict)
        assert 'batch_size' in config_dict
        assert 'cnn_filters' in config_dict
    
    def test_config_save_load(self):
        """Test config save and load"""
        config = ModelConfig(batch_size=256)
        
        with tempfile.TemporaryDirectory() as tmpdir:
            filepath = os.path.join(tmpdir, 'config.json')
            config.save(filepath)
            
            loaded_config = ModelConfig.load(filepath)
            assert loaded_config.batch_size == 256
    
    def test_lightweight_config(self):
        """Test lightweight configuration"""
        config = LIGHTWEIGHT_CONFIG
        
        assert len(config.cnn_filters) == 2
        assert config.batch_size == 128
        assert config.epochs == 50


class TestModelArchitecture:
    """Tests for model architecture (requires TensorFlow)"""
    
    @pytest.fixture
    def model_config(self):
        """Create test model configuration"""
        return ModelConfig(
            input_shape=(1, 10),  # Small input for testing
            num_classes=3,
            cnn_filters=[16, 32],
            lstm_units=[32],
            dense_units=[64],
            epochs=1
        )
    
    @pytest.mark.skipif(
        not os.environ.get('TEST_TENSORFLOW'),
        reason="TensorFlow tests disabled"
    )
    def test_model_build(self, model_config):
        """Test model building"""
        from model.train_model import NIDSModel
        
        nids_model = NIDSModel(model_config)
        model = nids_model.build_cnn_lstm_model()
        
        assert model is not None
        assert model.input_shape == (None, 1, 10)
        assert model.output_shape == (None, 3)
    
    @pytest.mark.skipif(
        not os.environ.get('TEST_TENSORFLOW'),
        reason="TensorFlow tests disabled"
    )
    def test_model_predict(self, model_config):
        """Test model prediction"""
        from model.train_model import NIDSModel
        
        nids_model = NIDSModel(model_config)
        model = nids_model.build_cnn_lstm_model()
        
        # Create dummy input
        X = np.random.randn(5, 1, 10)
        predictions = model.predict(X)
        
        assert predictions.shape == (5, 3)
        assert np.allclose(predictions.sum(axis=1), 1.0)  # Softmax sums to 1


class TestPredictor:
    """Tests for NIDSPredictor class"""
    
    @pytest.mark.skipif(
        not os.environ.get('TEST_TENSORFLOW'),
        reason="TensorFlow tests disabled"
    )
    def test_predictor_preprocess(self):
        """Test predictor preprocessing"""
        from model.predict import NIDSPredictor
        import pandas as pd
        
        # Create dummy model first
        from model.train_model import NIDSModel
        from model.config import ModelConfig
        
        config = ModelConfig(input_shape=(1, 5), num_classes=2)
        nids_model = NIDSModel(config)
        model = nids_model.build_cnn_lstm_model()
        
        with tempfile.TemporaryDirectory() as tmpdir:
            model_path = os.path.join(tmpdir, 'model.h5')
            model.save(model_path)
            
            predictor = NIDSPredictor(model_path)
            
            # Test preprocessing
            data = {'f1': 1, 'f2': 2, 'f3': 3, 'f4': 4, 'f5': 5}
            processed = predictor.preprocess(data)
            
            assert processed.shape == (1, 1, 5)


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
