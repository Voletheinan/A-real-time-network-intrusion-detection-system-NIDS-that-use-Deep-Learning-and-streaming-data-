"""
AI Model Consumer for NIDS
Consumes network traffic from Kafka and performs AI-based intrusion detection
"""

import json
import time
import numpy as np
import pandas as pd
from typing import Optional, Dict, List, Callable
from datetime import datetime
import logging
import argparse
import sys
import os
import warnings
import requests
from threading import Thread
from queue import Queue

# Add paths
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STREAMING_DIR = os.path.dirname(SCRIPT_DIR)
PROJECT_DIR = os.path.dirname(STREAMING_DIR)
sys.path.insert(0, STREAMING_DIR)
sys.path.insert(0, PROJECT_DIR)

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from config import KafkaConfig

# Suppress TensorFlow warnings
os.environ['TF_CPP_MIN_LOG_LEVEL'] = '2'

# Suppress sklearn feature names warning
warnings.filterwarnings('ignore', category=UserWarning, module='sklearn')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# LuFlow feature columns - must match model training
FEATURE_COLUMNS = [
    'avg_ipt', 'bytes_in', 'bytes_out', 'dest_ip', 'dest_port',
    'entropy', 'num_pkts_in', 'num_pkts_out', 'proto', 'src_ip',
    'src_port', 'time_end', 'time_start', 'total_entropy', 'duration'
]

LABEL_NAMES = {0: 'benign', 1: 'malicious', 2: 'outlier'}
LABEL_EMOJI = {0: '🟢', 1: '🔴', 2: '🟡'}


class AIModelConsumer:
    """
    Kafka Consumer with AI Model for real-time intrusion detection
    """
    
    def __init__(self, bootstrap_servers: str = 'localhost:9092',
                 topic: str = 'network-traffic-raw',
                 group_id: str = 'nids-ai-consumer',
                 model_path: Optional[str] = None,
                 scaler_path: Optional[str] = None,
                 dashboard_url: Optional[str] = 'http://localhost:3000',
                 skip_scaling: bool = False):
        """
        Initialize AI Consumer
        
        Args:
            bootstrap_servers: Kafka broker address
            topic: Kafka topic to consume from
            group_id: Consumer group ID
            model_path: Path to trained Keras model
            scaler_path: Path to fitted StandardScaler
            dashboard_url: Dashboard URL for real-time updates
            skip_scaling: Skip feature scaling (use if data is pre-scaled)
        """
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.model_path = model_path
        self.scaler_path = scaler_path
        self.dashboard_url = dashboard_url
        self.skip_scaling = skip_scaling
        
        self.consumer = None
        self.producer = None  # For sending predictions/alerts
        
        # Dashboard notification queue
        self._dashboard_queue = Queue()
        self._dashboard_thread = None
        self._dashboard_connected = False
        self.model = None
        self.scaler = None
        
        self.running = False
        
        # Statistics
        self.stats = {
            'messages': 0,
            'predictions': 0,
            'benign': 0,
            'malicious': 0,
            'outlier': 0,
            'correct': 0,
            'wrong': 0,
            'alerts': 0
        }
        
        # Callbacks
        self.callbacks: Dict[str, List[Callable]] = {
            'on_message': [],
            'on_prediction': [],
            'on_alert': []
        }
    
    def _start_dashboard_notifier(self):
        """Start background thread for dashboard notifications"""
        if self._dashboard_thread and self._dashboard_thread.is_alive():
            return
        
        def notifier_worker():
            batch = []
            last_send = time.time()
            batch_size = 10
            batch_interval = 0.5  # Send batch every 0.5s
            
            while self.running or not self._dashboard_queue.empty():
                try:
                    # Try to get from queue with timeout
                    try:
                        item = self._dashboard_queue.get(timeout=0.1)
                        batch.append(item)
                    except:
                        pass
                    
                    # Send batch if full or timeout
                    current_time = time.time()
                    if len(batch) >= batch_size or (batch and current_time - last_send >= batch_interval):
                        self._send_to_dashboard_batch(batch)
                        batch = []
                        last_send = current_time
                        
                except Exception as e:
                    logger.debug(f"Dashboard notifier error: {e}")
            
            # Send remaining
            if batch:
                self._send_to_dashboard_batch(batch)
        
        self._dashboard_thread = Thread(target=notifier_worker, daemon=True)
        self._dashboard_thread.start()
    
    def _send_to_dashboard_batch(self, predictions: list):
        """Send batch predictions to dashboard"""
        if not self.dashboard_url or not predictions:
            return
        
        try:
            response = requests.post(
                f"{self.dashboard_url}/api/predictions/batch",
                json={'predictions': predictions},
                timeout=2
            )
            if response.ok and not self._dashboard_connected:
                self._dashboard_connected = True
                logger.info(f"📊 Connected to Dashboard: {self.dashboard_url}")
        except requests.exceptions.RequestException:
            if self._dashboard_connected:
                self._dashboard_connected = False
                logger.debug("Dashboard connection lost")
    
    def _notify_dashboard(self, prediction_data: dict):
        """Queue prediction for dashboard notification"""
        if self.dashboard_url:
            self._dashboard_queue.put(prediction_data)
    
    def load_model(self) -> bool:
        """Load AI model and scaler"""
        if not self.model_path:
            logger.warning("⚠️ No model path provided - running without AI")
            return False
        
        try:
            import tensorflow as tf
            import joblib
            
            # Load model
            logger.info(f"🧠 Loading model: {self.model_path}")
            self.model = tf.keras.models.load_model(self.model_path)
            logger.info(f"   Model loaded: {self.model.input_shape} → {self.model.output_shape}")
            
            # Load scaler
            if self.scaler_path and os.path.exists(self.scaler_path):
                logger.info(f"📊 Loading scaler: {self.scaler_path}")
                self.scaler = joblib.load(self.scaler_path)
                logger.info("   Scaler loaded")
            
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to load model: {e}")
            return False
    
    def connect(self) -> bool:
        """Connect to Kafka"""
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                auto_offset_reset='latest',
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode('utf-8')),
                key_deserializer=lambda k: k.decode('utf-8') if k else None,
                consumer_timeout_ms=1000
            )
            logger.info(f"✅ Connected to Kafka: {self.bootstrap_servers}")
            logger.info(f"   Topic: {self.topic}")
            return True
            
        except KafkaError as e:
            logger.error(f"❌ Failed to connect to Kafka: {e}")
            return False
    
    def register_callback(self, event: str, callback: Callable):
        """Register event callback"""
        if event in self.callbacks:
            self.callbacks[event].append(callback)
    
    def _trigger_callbacks(self, event: str, data: Dict):
        """Trigger registered callbacks"""
        for callback in self.callbacks.get(event, []):
            try:
                callback(data)
            except Exception as e:
                logger.error(f"Callback error: {e}")
    
    def extract_features(self, message: Dict) -> np.ndarray:
        """
        Extract feature vector from message
        
        Args:
            message: Kafka message data
            
        Returns:
            Feature array for model prediction
        """
        features = []
        for col in FEATURE_COLUMNS:
            value = message.get(col, 0)
            try:
                features.append(float(value) if value is not None else 0.0)
            except (ValueError, TypeError):
                features.append(0.0)
        
        return np.array(features).reshape(1, -1)
    
    def predict(self, features: np.ndarray) -> Dict:
        """
        Make prediction using AI model
        
        Args:
            features: Feature array
            
        Returns:
            Prediction result dictionary
        """
        if self.model is None:
            return {'predicted_class': 0, 'class_name': 'unknown', 'confidence': 0.0}
        
        # Scale features if scaler available and not skipping
        if self.scaler is not None and not self.skip_scaling:
            try:
                features = self.scaler.transform(features)
            except Exception as e:
                logger.debug(f"Scaler error: {e}")
        
        # Reshape for CNN-LSTM: (samples, features, 1) - model expects (None, 15, 1)
        features_reshaped = features.reshape(features.shape[0], features.shape[1], 1)
        
        # Get prediction
        probabilities = self.model.predict(features_reshaped, verbose=0)
        predicted_class = int(np.argmax(probabilities, axis=1)[0])
        confidence = float(np.max(probabilities))
        
        return {
            'predicted_class': predicted_class,
            'class_name': LABEL_NAMES.get(predicted_class, f'unknown_{predicted_class}'),
            'confidence': confidence,
            'probabilities': {
                LABEL_NAMES[i]: float(probabilities[0][i])
                for i in range(len(probabilities[0]))
            }
        }
    
    def process_message(self, message) -> Dict:
        """
        Process a single Kafka message
        
        Args:
            message: Kafka consumer message
            
        Returns:
            Processing result
        """
        self.stats['messages'] += 1
        data = message.value
        flow_id = message.key or data.get('flow_id', f'flow-{self.stats["messages"]}')
        
        # Trigger message callback
        self._trigger_callbacks('on_message', {'flow_id': flow_id, 'data': data})
        
        result = {
            'flow_id': flow_id,
            'timestamp': datetime.now().isoformat(),
            'ground_truth': None,
            'prediction': None
        }
        
        # Get ground truth if available
        if '_label' in data and data['_label'] is not None:
            result['ground_truth'] = {
                'label': data['_label'],
                'label_name': LABEL_NAMES.get(data['_label'], 'unknown')
            }
        
        # Make prediction if model loaded
        if self.model is not None:
            features = self.extract_features(data)
            prediction = self.predict(features)
            result['prediction'] = prediction
            self.stats['predictions'] += 1
            
            # Update class counts
            predicted_class = prediction['predicted_class']
            if predicted_class == 0:
                self.stats['benign'] += 1
            elif predicted_class == 1:
                self.stats['malicious'] += 1
            else:
                self.stats['outlier'] += 1
            
            # Check accuracy against ground truth
            if result['ground_truth'] is not None:
                if predicted_class == result['ground_truth']['label']:
                    self.stats['correct'] += 1
                    result['correct'] = True
                else:
                    self.stats['wrong'] += 1
                    result['correct'] = False
            
            # Trigger prediction callback
            self._trigger_callbacks('on_prediction', result)
            
            # Generate alert for malicious traffic
            if predicted_class == 1 and prediction['confidence'] >= 0.5:
                self.stats['alerts'] += 1
                alert = {
                    'flow_id': flow_id,
                    'alert_level': self._get_alert_level(prediction['confidence']),
                    'class_name': prediction['class_name'],
                    'confidence': prediction['confidence'],
                    'timestamp': result['timestamp']
                }
                self._trigger_callbacks('on_alert', alert)
            
            # Notify dashboard
            dashboard_data = {
                'flow_id': flow_id,
                'prediction': prediction['class_name'],
                'class_name': prediction['class_name'],
                'confidence': prediction['confidence'],
                'src_ip': str(data.get('src_ip', 'N/A')),
                'dest_ip': str(data.get('dest_ip', 'N/A')),
                'timestamp': result['timestamp']
            }
            if result['ground_truth']:
                dashboard_data['truth'] = result['ground_truth']['label_name']
            self._notify_dashboard(dashboard_data)
        
        return result
    
    def _get_alert_level(self, confidence: float) -> str:
        """Determine alert level based on confidence"""
        if confidence >= 0.9:
            return 'CRITICAL'
        elif confidence >= 0.7:
            return 'HIGH'
        elif confidence >= 0.5:
            return 'MEDIUM'
        return 'LOW'
    
    def start(self, max_messages: Optional[int] = None, verbose: bool = True):
        """
        Start consuming and predicting
        
        Args:
            max_messages: Maximum messages to process (None = unlimited)
            verbose: Print detailed logs
        """
        if not self.consumer:
            if not self.connect():
                return
        
        self.running = True
        start_time = time.time()
        last_log_time = start_time
        
        print("\n" + "="*70)
        print("  Kafka → AI Model Consumer")
        print("="*70)
        print(f"  Topic:      {self.topic}")
        print(f"  Model:      {'Loaded' if self.model else 'Not loaded'}")
        print(f"  Max msgs:   {max_messages or 'unlimited'}")
        print("="*70)
        print("\n  Waiting for messages... (Ctrl+C to stop)\n")
        
        # Start dashboard notifier
        self._start_dashboard_notifier()
        
        # Notify dashboard that consumer is online
        if self.dashboard_url:
            try:
                requests.post(
                    f"{self.dashboard_url}/api/system-status",
                    json={'consumer': True, 'model': self.model is not None},
                    timeout=2
                )
            except:
                pass
        
        try:
            while self.running:
                # Poll messages
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        result = self.process_message(message)
                        
                        # Verbose output
                        if verbose and result['prediction']:
                            pred = result['prediction']
                            emoji = LABEL_EMOJI.get(pred['predicted_class'], '❓')
                            
                            log_msg = (
                                f"{emoji} [{pred['class_name'].upper():10}] "
                                f"conf={pred['confidence']:.2f}"
                            )
                            
                            if result['ground_truth']:
                                gt = result['ground_truth']['label_name']
                                correct_mark = "✓" if result.get('correct') else "✗"
                                log_msg += f" | truth={gt} {correct_mark}"
                            
                            print(f"  {log_msg}")
                        
                        # Check max messages
                        if max_messages and self.stats['messages'] >= max_messages:
                            logger.info(f"Reached max messages: {max_messages}")
                            self.running = False
                            break
                    
                    if not self.running:
                        break
                
                # Periodic stats log
                current_time = time.time()
                if current_time - last_log_time >= 10:
                    self._log_running_stats(start_time)
                    last_log_time = current_time
                    
        except KeyboardInterrupt:
            print("\n\n  ⚠️ Interrupted by user")
        finally:
            self.running = False
            
            # Notify dashboard that consumer is offline
            if self.dashboard_url:
                try:
                    requests.post(
                        f"{self.dashboard_url}/api/system-status",
                        json={'consumer': False},
                        timeout=2
                    )
                except:
                    pass
            
            self._print_final_stats(start_time)
    
    def _log_running_stats(self, start_time: float):
        """Log running statistics"""
        elapsed = time.time() - start_time
        rate = self.stats['messages'] / elapsed if elapsed > 0 else 0
        
        accuracy = 0
        if self.stats['correct'] + self.stats['wrong'] > 0:
            accuracy = self.stats['correct'] / (self.stats['correct'] + self.stats['wrong']) * 100
        
        logger.info(
            f"📊 Stats | Msgs: {self.stats['messages']} | "
            f"Rate: {rate:.1f}/s | "
            f"Acc: {accuracy:.1f}% | "
            f"Alerts: {self.stats['alerts']}"
        )
    
    def _print_final_stats(self, start_time: float):
        """Print final statistics"""
        elapsed = time.time() - start_time
        
        total_predictions = self.stats['correct'] + self.stats['wrong']
        accuracy = self.stats['correct'] / total_predictions * 100 if total_predictions > 0 else 0
        
        print("\n" + "="*70)
        print("  Consumer Statistics")
        print("="*70)
        print(f"  Duration:          {elapsed:.1f}s")
        print(f"  Messages:          {self.stats['messages']}")
        print(f"  Predictions:       {self.stats['predictions']}")
        print(f"  Throughput:        {self.stats['messages']/elapsed:.1f} msg/s")
        print("-"*70)
        print(f"  🟢 Benign:         {self.stats['benign']}")
        print(f"  🔴 Malicious:      {self.stats['malicious']}")
        print(f"  🟡 Outlier:        {self.stats['outlier']}")
        print("-"*70)
        if total_predictions > 0:
            print(f"  Accuracy:          {accuracy:.2f}%")
            print(f"  Correct:           {self.stats['correct']}")
            print(f"  Wrong:             {self.stats['wrong']}")
        print(f"  🚨 Alerts:         {self.stats['alerts']}")
        print("="*70 + "\n")
    
    def stop(self):
        """Stop consumer"""
        self.running = False
    
    def close(self):
        """Close connections"""
        if self.consumer:
            self.consumer.close()
            logger.info("Consumer closed")
    
    def __enter__(self):
        self.connect()
        self.load_model()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


def main():
    parser = argparse.ArgumentParser(
        description='AI Model Consumer for NIDS',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run with model
  python ai_consumer.py --model ../../Data/models/cnn_lstm_luflow.keras --scaler ../../processed_data/standard_scaler.joblib
  
  # Limit messages
  python ai_consumer.py --model model.keras --max-messages 1000
  
  # Custom Kafka settings
  python ai_consumer.py --broker localhost:9092 --topic my-topic --model model.keras
        """
    )
    
    parser.add_argument('--broker', type=str, default='localhost:9092',
                        help='Kafka bootstrap servers')
    parser.add_argument('--topic', type=str, default='network-traffic-raw',
                        help='Kafka topic')
    parser.add_argument('--group', type=str, default='nids-ai-consumer',
                        help='Consumer group ID')
    parser.add_argument('--model', type=str, default=None,
                        help='Path to Keras model')
    parser.add_argument('--scaler', type=str, default=None,
                        help='Path to StandardScaler')
    parser.add_argument('--max-messages', type=int, default=None,
                        help='Maximum messages to process')
    parser.add_argument('--dashboard', type=str, default='http://localhost:3000',
                        help='Dashboard URL for real-time updates')
    parser.add_argument('--quiet', action='store_true',
                        help='Suppress verbose output')
    parser.add_argument('--skip-scaling', action='store_true',
                        help='Skip feature scaling (use if data is pre-scaled)')
    
    args = parser.parse_args()
    
    with AIModelConsumer(
        bootstrap_servers=args.broker,
        topic=args.topic,
        group_id=args.group,
        model_path=args.model,
        scaler_path=args.scaler,
        dashboard_url=args.dashboard,
        skip_scaling=args.skip_scaling
    ) as consumer:
        consumer.start(
            max_messages=args.max_messages,
            verbose=not args.quiet
        )


if __name__ == '__main__':
    main()
