"""
Kafka Consumer for NIDS
Consumes network traffic data and performs real-time prediction
"""

import json
import time
from typing import Dict, List, Optional, Callable
from datetime import datetime
import logging
import threading

from kafka import KafkaConsumer
from kafka.errors import KafkaError

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import KafkaConfig

# Add model path
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from model.predict import NIDSPredictor

# LuFlow feature columns - matching model training
FEATURE_COLUMNS = [
    'avg_ipt', 'bytes_in', 'bytes_out', 'dest_ip', 'dest_port',
    'entropy', 'num_pkts_in', 'num_pkts_out', 'proto', 'src_ip',
    'src_port', 'time_end', 'time_start', 'total_entropy', 'duration'
]

# Label mapping
LABEL_NAMES = {
    0: 'benign',
    1: 'malicious',
    2: 'outlier'
}


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class NIDSKafkaConsumer:
    """Kafka Consumer for real-time network intrusion detection"""
    
    def __init__(self, config: Optional[KafkaConfig] = None,
                 predictor: Optional[NIDSPredictor] = None):
        """
        Initialize Kafka Consumer
        
        Args:
            config: Kafka configuration object
            predictor: NIDS predictor for making predictions
        """
        self.config = config or KafkaConfig()
        self.consumer = None
        self.predictor = predictor
        self.running = False
        
        self.message_count = 0
        self.prediction_count = 0
        self.alert_count = 0
        
        self.callbacks: Dict[str, List[Callable]] = {
            'on_message': [],
            'on_prediction': [],
            'on_alert': []
        }
    
    def connect(self, topics: Optional[List[str]] = None) -> None:
        """
        Connect to Kafka broker and subscribe to topics
        
        Args:
            topics: List of topics to subscribe to
        """
        if topics is None:
            topics = [self.config.raw_traffic_topic]
        
        try:
            consumer_config = self.config.get_consumer_config()
            
            self.consumer = KafkaConsumer(
                *topics,
                **consumer_config,
                value_deserializer=lambda v: json.loads(v.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8') if k else None
            )
            
            logger.info(f"Connected to Kafka and subscribed to: {topics}")
        except KafkaError as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            raise
    
    def register_callback(self, event: str, callback: Callable) -> None:
        """
        Register a callback for specific events
        
        Args:
            event: Event name ('on_message', 'on_prediction', 'on_alert')
            callback: Callback function
        """
        if event in self.callbacks:
            self.callbacks[event].append(callback)
    
    def _trigger_callbacks(self, event: str, data: Dict) -> None:
        """Trigger all callbacks for an event"""
        for callback in self.callbacks.get(event, []):
            try:
                callback(data)
            except Exception as e:
                logger.error(f"Callback error: {e}")
    
    def process_message(self, message) -> Optional[Dict]:
        """
        Process a single message from Kafka
        
        Args:
            message: Kafka message
            
        Returns:
            Prediction result if predictor is available
        """
        self.message_count += 1
        
        # Extract data
        data = message.value
        flow_id = message.key or data.get('flow_id', f'unknown-{self.message_count}')
        
        # Trigger message callback
        self._trigger_callbacks('on_message', {
            'flow_id': flow_id,
            'data': data,
            'timestamp': datetime.now().isoformat()
        })
        
        # Make prediction if predictor is available
        prediction_result = None
        if self.predictor:
            try:
                # Extract only the expected feature columns for prediction
                features = {}
                for col in FEATURE_COLUMNS:
                    if col in data:
                        features[col] = data[col]
                    else:
                        # Default value if feature is missing
                        features[col] = 0.0
                        logger.debug(f"Missing feature '{col}' - using default 0.0")
                
                prediction_result = self.predictor.predict_stream(features)
                self.prediction_count += 1
                
                # Map predicted class to name if not already set
                if 'class_name' not in prediction_result or prediction_result['class_name'].isdigit():
                    pred_class = prediction_result.get('predicted_class', 0)
                    prediction_result['class_name'] = LABEL_NAMES.get(pred_class, f'unknown_{pred_class}')
                
                # Determine if attack based on label (0 = benign, 1 = malicious, 2 = outlier)
                pred_class = prediction_result.get('predicted_class', 0)
                is_attack = pred_class == 1  # Only malicious is considered attack
                is_anomaly = pred_class == 2  # Outlier is anomaly
                prediction_result['is_attack'] = is_attack
                prediction_result['is_anomaly'] = is_anomaly
                
                # Include ground truth if available
                if '_label' in data:
                    prediction_result['ground_truth'] = {
                        'label': data['_label'],
                        'label_name': LABEL_NAMES.get(data['_label'], 'unknown'),
                        'correct': data['_label'] == pred_class
                    }
                
                # Trigger prediction callback
                self._trigger_callbacks('on_prediction', {
                    'flow_id': flow_id,
                    'prediction': prediction_result
                })
                
                # Check for alert (malicious or high-confidence outlier)
                should_alert = is_attack or (is_anomaly and prediction_result['confidence'] >= 0.8)
                
                if should_alert:
                    self.alert_count += 1
                    alert_data = {
                        'flow_id': flow_id,
                        'alert_level': prediction_result['alert']['level'],
                        'attack_type': prediction_result['class_name'],
                        'confidence': prediction_result['confidence'],
                        'message': prediction_result['alert']['message'],
                        'timestamp': datetime.now().isoformat(),
                        'is_anomaly': is_anomaly
                    }
                    
                    self._trigger_callbacks('on_alert', alert_data)
                    
                    if is_attack:
                        logger.warning(f"🚨 {prediction_result['alert']['message']}")
                    else:
                        logger.info(f"🟡 Anomaly detected: {prediction_result['class_name']} ({prediction_result['confidence']:.2%})")
                
            except Exception as e:
                logger.error(f"Prediction error: {e}")
                import traceback
                logger.debug(traceback.format_exc())
        
        return prediction_result
    
    def start(self, max_messages: Optional[int] = None) -> None:
        """
        Start consuming messages
        
        Args:
            max_messages: Maximum number of messages to process (None = infinite)
        """
        if not self.consumer:
            self.connect()
        
        self.running = True
        logger.info("Starting consumer...")
        
        try:
            while self.running:
                # Poll for messages
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        self.process_message(message)
                        
                        if max_messages and self.message_count >= max_messages:
                            logger.info(f"Reached max messages: {max_messages}")
                            self.running = False
                            break
                    
                    if not self.running:
                        break
                
        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        finally:
            self.stop()
    
    def start_async(self) -> threading.Thread:
        """
        Start consumer in a separate thread
        
        Returns:
            Thread object
        """
        thread = threading.Thread(target=self.start)
        thread.daemon = True
        thread.start()
        return thread
    
    def stop(self) -> None:
        """Stop the consumer"""
        self.running = False
        if self.consumer:
            self.consumer.close()
            logger.info(f"Consumer stopped. Processed: {self.message_count} messages")
    
    def get_stats(self) -> Dict:
        """Get consumer statistics"""
        return {
            'messages_processed': self.message_count,
            'predictions_made': self.prediction_count,
            'alerts_generated': self.alert_count,
            'attack_rate': self.alert_count / max(self.prediction_count, 1) * 100,
            'is_running': self.running
        }
    
    def __enter__(self):
        self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.stop()


def main():
    """Main function for testing consumer"""
    import argparse
    
    parser = argparse.ArgumentParser(description='NIDS Kafka Consumer')
    parser.add_argument('--model', type=str, help='Path to trained model')
    parser.add_argument('--scaler', type=str, help='Path to fitted scaler')
    parser.add_argument('--encoder', type=str, help='Path to label encoder')
    parser.add_argument('--max-messages', type=int, default=10, help='Max messages to process')
    
    args = parser.parse_args()
    
    config = KafkaConfig()
    
    # Initialize predictor if model path provided
    predictor = None
    if args.model:
        try:
            predictor = NIDSPredictor(
                model_path=args.model,
                scaler_path=args.scaler,
                encoder_path=args.encoder
            )
            logger.info("Predictor initialized successfully")
        except Exception as e:
            logger.warning(f"Could not initialize predictor: {e}")
    
    # Define callbacks
    def on_message(data):
        logger.info(f"📥 Received: {data['flow_id']}")
    
    def on_prediction(data):
        pred = data['prediction']
        status = "🔴" if pred.get('is_attack') else ("🟡" if pred.get('is_anomaly') else "🟢")
        logger.info(f"{status} Prediction: {pred['class_name']} ({pred['confidence']:.2%})")
        
        # Show ground truth if available
        if 'ground_truth' in pred:
            gt = pred['ground_truth']
            correct = "✓" if gt['correct'] else "✗"
            logger.info(f"    Ground truth: {gt['label_name']} {correct}")
    
    def on_alert(data):
        level_emoji = {
            'critical': '🔴🔴🔴',
            'high': '🔴🔴',
            'medium': '🟠',
            'low': '🟡'
        }
        emoji = level_emoji.get(data['alert_level'], '⚠️')
        logger.warning(f"{emoji} ALERT [{data['alert_level'].upper()}]: {data['message']}")
    
    print("\n" + "="*60)
    print("NIDS Kafka Consumer")
    print("="*60)
    print(f"Model: {'Loaded' if predictor else 'Not loaded'}")
    print(f"Max messages: {args.max_messages}")
    print("-"*60)
    
    with NIDSKafkaConsumer(config, predictor=predictor) as consumer:
        consumer.register_callback('on_message', on_message)
        consumer.register_callback('on_prediction', on_prediction)
        consumer.register_callback('on_alert', on_alert)
        
        # Start consuming (will run until interrupted or max messages)
        consumer.start(max_messages=args.max_messages)
        
        print("\n" + "-"*60)
        stats = consumer.get_stats()
        print("Consumer Statistics:")
        print(f"  Messages processed: {stats['messages_processed']}")
        print(f"  Predictions made:   {stats['predictions_made']}")
        print(f"  Alerts generated:   {stats['alerts_generated']}")
        print(f"  Attack rate:        {stats['attack_rate']:.1f}%")


if __name__ == "__main__":
    main()
