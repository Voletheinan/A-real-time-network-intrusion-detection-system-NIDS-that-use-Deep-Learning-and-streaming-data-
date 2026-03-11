"""
NIDS Real-Time Streaming Pipeline
Main entry point for the complete streaming system
"""

import argparse
import time
import threading
import signal
import sys
import os
from typing import Optional
from datetime import datetime
import logging

# Add paths
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from streaming.config import KafkaConfig
from streaming.producer.kafka_producer import NIDSKafkaProducer
from streaming.consumer.kafka_consumer import NIDSKafkaConsumer
from streaming.simulator.stream_generator import StreamGenerator, FEATURE_COLUMNS


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class StreamingPipeline:
    """Main streaming pipeline orchestrator"""
    
    def __init__(self, config: KafkaConfig,
                 model_path: Optional[str] = None,
                 scaler_path: Optional[str] = None,
                 encoder_path: Optional[str] = None,
                 data_path: Optional[str] = None):
        """
        Initialize streaming pipeline
        
        Args:
            config: Kafka configuration
            model_path: Path to trained model for predictions
            scaler_path: Path to fitted scaler
            encoder_path: Path to label encoder
            data_path: Path to dataset for simulation
        """
        self.config = config
        self.model_path = model_path
        self.scaler_path = scaler_path
        self.encoder_path = encoder_path
        self.data_path = data_path
        
        self.producer = None
        self.consumer = None
        self.generator = None
        self.predictor = None
        
        self.running = False
        self.producer_thread = None
        self.consumer_thread = None
        
        # Statistics
        self.stats = {
            'start_time': None,
            'messages_sent': 0,
            'messages_received': 0,
            'predictions_correct': 0,
            'predictions_wrong': 0,
            'alerts': 0
        }
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info("\nReceived shutdown signal...")
        self.stop()
    
    def _load_predictor(self):
        """Load ML predictor if model path provided"""
        if not self.model_path:
            logger.warning("No model path provided - running without predictions")
            return None
        
        try:
            from model.predict import NIDSPredictor
            
            predictor = NIDSPredictor(
                model_path=self.model_path,
                scaler_path=self.scaler_path,
                encoder_path=self.encoder_path
            )
            logger.info("ML Predictor loaded successfully")
            return predictor
        except Exception as e:
            logger.error(f"Failed to load predictor: {e}")
            return None
    
    def _setup_callbacks(self):
        """Setup consumer callbacks"""
        
        def on_message(data):
            self.stats['messages_received'] += 1
        
        def on_prediction(data):
            pred = data['prediction']
            
            # Track accuracy if ground truth available
            if 'ground_truth' in pred:
                if pred['ground_truth']['correct']:
                    self.stats['predictions_correct'] += 1
                else:
                    self.stats['predictions_wrong'] += 1
        
        def on_alert(data):
            self.stats['alerts'] += 1
            logger.warning(f"🚨 ALERT: {data['message']}")
        
        self.consumer.register_callback('on_message', on_message)
        self.consumer.register_callback('on_prediction', on_prediction)
        self.consumer.register_callback('on_alert', on_alert)
    
    def _producer_worker(self, rate: float, duration: Optional[float],
                         use_data: bool, malicious_ratio: float):
        """Producer thread worker"""
        try:
            with NIDSKafkaProducer(self.config) as producer:
                logger.info("Producer connected to Kafka")
                
                # Initialize generator
                generator = StreamGenerator(
                    data_path=self.data_path,
                    scaler_path=self.scaler_path
                )
                
                # Stream data
                generator.stream_to_kafka(
                    producer=producer,
                    rate=rate,
                    duration=duration,
                    use_data=use_data,
                    malicious_ratio=malicious_ratio
                )
                
                self.stats['messages_sent'] = producer.message_count
                
        except Exception as e:
            logger.error(f"Producer error: {e}")
        finally:
            logger.info("Producer stopped")
    
    def _consumer_worker(self, max_messages: Optional[int]):
        """Consumer thread worker"""
        try:
            # Load predictor
            predictor = self._load_predictor()
            
            with NIDSKafkaConsumer(self.config, predictor=predictor) as consumer:
                self.consumer = consumer
                self._setup_callbacks()
                
                logger.info("Consumer connected to Kafka")
                
                # Start consuming
                consumer.start(max_messages=max_messages)
                
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            logger.info("Consumer stopped")
    
    def start(self, mode: str = 'both',
              rate: float = 10.0,
              duration: Optional[float] = None,
              max_messages: Optional[int] = None,
              use_data: bool = False,
              malicious_ratio: float = 0.2):
        """
        Start the streaming pipeline
        
        Args:
            mode: 'producer', 'consumer', or 'both'
            rate: Messages per second for producer
            duration: Duration in seconds (None = run until interrupted)
            max_messages: Max messages for consumer (None = unlimited)
            use_data: Use real dataset vs synthetic data
            malicious_ratio: Ratio of malicious traffic for synthetic mode
        """
        self.running = True
        self.stats['start_time'] = datetime.now()
        
        print("\n" + "="*70)
        print("  NIDS Real-Time Streaming Pipeline")
        print("="*70)
        print(f"  Mode:           {mode}")
        print(f"  Rate:           {rate} msg/s")
        print(f"  Duration:       {duration or 'unlimited'}s")
        print(f"  Data source:    {'Dataset' if use_data and self.data_path else 'Synthetic'}")
        print(f"  Malicious rate: {malicious_ratio*100:.1f}%")
        print(f"  Model:          {'Loaded' if self.model_path else 'None'}")
        print("="*70 + "\n")
        
        try:
            if mode in ['producer', 'both']:
                self.producer_thread = threading.Thread(
                    target=self._producer_worker,
                    args=(rate, duration, use_data, malicious_ratio),
                    daemon=True
                )
                self.producer_thread.start()
                logger.info("Producer thread started")
                
                # Give producer time to connect before starting consumer
                time.sleep(2)
            
            if mode in ['consumer', 'both']:
                self.consumer_thread = threading.Thread(
                    target=self._consumer_worker,
                    args=(max_messages,),
                    daemon=True
                )
                self.consumer_thread.start()
                logger.info("Consumer thread started")
            
            # Wait for threads to complete
            while self.running:
                # Check if threads are still alive
                producer_alive = self.producer_thread and self.producer_thread.is_alive()
                consumer_alive = self.consumer_thread and self.consumer_thread.is_alive()
                
                if mode == 'both' and not producer_alive and not consumer_alive:
                    logger.info("Both producer and consumer have stopped")
                    break
                elif mode == 'producer' and not producer_alive:
                    break
                elif mode == 'consumer' and not consumer_alive:
                    break
                
                # Print periodic stats
                self._print_stats()
                time.sleep(5)
                
        except KeyboardInterrupt:
            logger.info("Interrupted by user")
        finally:
            self.stop()
    
    def stop(self):
        """Stop the pipeline"""
        self.running = False
        
        # Wait for threads to finish
        if self.producer_thread and self.producer_thread.is_alive():
            self.producer_thread.join(timeout=5)
        
        if self.consumer_thread and self.consumer_thread.is_alive():
            self.consumer_thread.join(timeout=5)
        
        self._print_final_stats()
    
    def _print_stats(self):
        """Print running statistics"""
        if self.stats['start_time']:
            elapsed = (datetime.now() - self.stats['start_time']).total_seconds()
            recv_rate = self.stats['messages_received'] / max(elapsed, 1)
            
            total_preds = self.stats['predictions_correct'] + self.stats['predictions_wrong']
            accuracy = self.stats['predictions_correct'] / max(total_preds, 1) * 100
            
            logger.info(
                f"📊 Stats | Recv: {self.stats['messages_received']} "
                f"({recv_rate:.1f}/s) | Accuracy: {accuracy:.1f}% | "
                f"Alerts: {self.stats['alerts']}"
            )
    
    def _print_final_stats(self):
        """Print final statistics"""
        print("\n" + "="*70)
        print("  Pipeline Statistics")
        print("="*70)
        
        if self.stats['start_time']:
            elapsed = (datetime.now() - self.stats['start_time']).total_seconds()
            
            print(f"  Duration:            {elapsed:.1f} seconds")
            print(f"  Messages sent:       {self.stats['messages_sent']}")
            print(f"  Messages received:   {self.stats['messages_received']}")
            
            total_preds = self.stats['predictions_correct'] + self.stats['predictions_wrong']
            if total_preds > 0:
                accuracy = self.stats['predictions_correct'] / total_preds * 100
                print(f"  Predictions:         {total_preds}")
                print(f"  Accuracy:            {accuracy:.2f}%")
                print(f"  Correct:             {self.stats['predictions_correct']}")
                print(f"  Wrong:               {self.stats['predictions_wrong']}")
            
            print(f"  Alerts generated:    {self.stats['alerts']}")
            
            if elapsed > 0:
                print(f"  Throughput:          {self.stats['messages_received']/elapsed:.1f} msg/s")
        
        print("="*70 + "\n")


def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(
        description='NIDS Real-Time Streaming Pipeline',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run both producer and consumer with synthetic data
  python main.py --mode both --rate 10 --duration 60
  
  # Run producer only with dataset
  python main.py --mode producer --data ../processed_data/test_processed.csv
  
  # Run consumer with prediction model
  python main.py --mode consumer --model ../Data/models/cnn_lstm_luflow.keras
  
  # Full pipeline with model
  python main.py --mode both --model ../Data/models/cnn_lstm_luflow.keras \\
                 --scaler ../processed_data/standard_scaler.joblib
        """
    )
    
    parser.add_argument('--mode', choices=['producer', 'consumer', 'both'],
                        default='both', help='Pipeline mode')
    parser.add_argument('--rate', type=float, default=10.0,
                        help='Messages per second')
    parser.add_argument('--duration', type=float, default=None,
                        help='Duration in seconds (default: unlimited)')
    parser.add_argument('--max-messages', type=int, default=None,
                        help='Max messages for consumer')
    
    # Data options
    parser.add_argument('--data', type=str, default=None,
                        help='Path to dataset CSV for streaming')
    parser.add_argument('--synthetic', action='store_true',
                        help='Use synthetic data generation')
    parser.add_argument('--malicious-ratio', type=float, default=0.2,
                        help='Ratio of malicious traffic for synthetic mode')
    
    # Model options
    parser.add_argument('--model', type=str, default=None,
                        help='Path to trained model for predictions')
    parser.add_argument('--scaler', type=str, default=None,
                        help='Path to fitted scaler')
    parser.add_argument('--encoder', type=str, default=None,
                        help='Path to label encoder')
    
    # Kafka options
    parser.add_argument('--bootstrap-servers', type=str, default='localhost:9092',
                        help='Kafka bootstrap servers')
    
    args = parser.parse_args()
    
    # Create Kafka config
    config = KafkaConfig()
    config.bootstrap_servers = args.bootstrap_servers
    
    # Create and start pipeline
    pipeline = StreamingPipeline(
        config=config,
        model_path=args.model,
        scaler_path=args.scaler,
        encoder_path=args.encoder,
        data_path=args.data
    )
    
    # Determine if using real data
    use_data = args.data is not None and not args.synthetic
    
    pipeline.start(
        mode=args.mode,
        rate=args.rate,
        duration=args.duration,
        max_messages=args.max_messages,
        use_data=use_data,
        malicious_ratio=args.malicious_ratio
    )


if __name__ == '__main__':
    main()
