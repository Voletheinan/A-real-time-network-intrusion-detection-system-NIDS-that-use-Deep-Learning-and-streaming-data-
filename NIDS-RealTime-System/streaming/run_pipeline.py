"""
NIDS Streaming Pipeline Runner
Runs the complete CSV → Kafka → AI Model pipeline
"""

import subprocess
import sys
import os
import time
import signal
import argparse
import threading
from datetime import datetime

# Get paths
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.dirname(SCRIPT_DIR)
ROOT_DIR = os.path.dirname(PROJECT_DIR)

# Default paths
DEFAULT_CSV = os.path.join(ROOT_DIR, 'processed_data', 'test_processed.csv')
DEFAULT_MODEL = os.path.join(ROOT_DIR, 'Data', 'models', 'cnn_lstm_luflow.keras')
DEFAULT_SCALER = os.path.join(ROOT_DIR, 'processed_data', 'standard_scaler.joblib')


class PipelineRunner:
    """Manages producer and consumer processes"""
    
    def __init__(self):
        self.producer_proc = None
        self.consumer_proc = None
        self.running = False
    
    def start_producer(self, csv_path: str, rate: float, duration: float,
                       broker: str, topic: str, loop: bool):
        """Start the producer process"""
        cmd = [
            sys.executable, '-m', 'streaming.producer.csv_producer',
            '--csv', csv_path,
            '--rate', str(rate),
            '--broker', broker,
            '--topic', topic
        ]
        if duration:
            cmd.extend(['--duration', str(duration)])
        if loop:
            cmd.append('--loop')
        
        self.producer_proc = subprocess.Popen(
            cmd,
            cwd=PROJECT_DIR,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1
        )
        
        # Print producer output in thread
        def read_output():
            for line in iter(self.producer_proc.stdout.readline, ''):
                if line:
                    print(f"[PRODUCER] {line.rstrip()}")
        
        threading.Thread(target=read_output, daemon=True).start()
    
    def start_consumer(self, model_path: str, scaler_path: str,
                       broker: str, topic: str, max_messages: int):
        """Start the consumer process"""
        cmd = [
            sys.executable, '-m', 'streaming.consumer.ai_consumer',
            '--broker', broker,
            '--topic', topic
        ]
        if model_path and os.path.exists(model_path):
            cmd.extend(['--model', model_path])
        if scaler_path and os.path.exists(scaler_path):
            cmd.extend(['--scaler', scaler_path])
        if max_messages:
            cmd.extend(['--max-messages', str(max_messages)])
        
        self.consumer_proc = subprocess.Popen(
            cmd,
            cwd=PROJECT_DIR,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1
        )
        
        # Print consumer output in thread
        def read_output():
            for line in iter(self.consumer_proc.stdout.readline, ''):
                if line:
                    print(f"[CONSUMER] {line.rstrip()}")
        
        threading.Thread(target=read_output, daemon=True).start()
    
    def stop(self):
        """Stop all processes"""
        self.running = False
        
        if self.producer_proc:
            self.producer_proc.terminate()
            try:
                self.producer_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.producer_proc.kill()
        
        if self.consumer_proc:
            self.consumer_proc.terminate()
            try:
                self.consumer_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.consumer_proc.kill()
    
    def wait(self):
        """Wait for processes to complete"""
        while self.running:
            # Check if processes are still running
            producer_alive = self.producer_proc and self.producer_proc.poll() is None
            consumer_alive = self.consumer_proc and self.consumer_proc.poll() is None
            
            if not producer_alive and not consumer_alive:
                break
            
            time.sleep(1)


def main():
    parser = argparse.ArgumentParser(
        description='NIDS Complete Streaming Pipeline',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run with defaults
  python run_pipeline.py
  
  # Run with custom CSV and duration
  python run_pipeline.py --csv data.csv --duration 120 --rate 20
  
  # Run consumer only (producer in another terminal)
  python run_pipeline.py --mode consumer
  
  # Run producer only
  python run_pipeline.py --mode producer --csv data.csv
        """
    )
    
    # Mode selection
    parser.add_argument('--mode', choices=['both', 'producer', 'consumer'],
                        default='both', help='Pipeline mode')
    
    # Producer options
    parser.add_argument('--csv', type=str, default=DEFAULT_CSV,
                        help='Path to CSV file')
    parser.add_argument('--rate', type=float, default=10.0,
                        help='Messages per second')
    parser.add_argument('--duration', type=float, default=60.0,
                        help='Duration in seconds')
    parser.add_argument('--loop', action='store_true',
                        help='Loop through data')
    
    # Consumer options
    parser.add_argument('--model', type=str, default=DEFAULT_MODEL,
                        help='Path to Keras model')
    parser.add_argument('--scaler', type=str, default=DEFAULT_SCALER,
                        help='Path to StandardScaler')
    parser.add_argument('--max-messages', type=int, default=None,
                        help='Max messages for consumer')
    
    # Kafka options
    parser.add_argument('--broker', type=str, default='localhost:9092',
                        help='Kafka broker')
    parser.add_argument('--topic', type=str, default='network-traffic-raw',
                        help='Kafka topic')
    
    args = parser.parse_args()
    
    # Print banner
    print("\n" + "="*70)
    print("  🔒 NIDS Real-Time Streaming Pipeline")
    print("="*70)
    print(f"  Mode:       {args.mode}")
    print(f"  Broker:     {args.broker}")
    print(f"  Topic:      {args.topic}")
    if args.mode in ['both', 'producer']:
        print(f"  CSV:        {args.csv}")
        print(f"  Rate:       {args.rate} msg/s")
        print(f"  Duration:   {args.duration}s")
    if args.mode in ['both', 'consumer']:
        print(f"  Model:      {args.model if os.path.exists(args.model) else 'Not found'}")
    print("="*70)
    print("\n  Press Ctrl+C to stop\n")
    
    runner = PipelineRunner()
    
    # Handle signals
    def signal_handler(signum, frame):
        print("\n\n  🛑 Stopping pipeline...")
        runner.stop()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        runner.running = True
        
        # Start consumer first (so it's ready for messages)
        if args.mode in ['both', 'consumer']:
            print("  Starting Consumer...")
            runner.start_consumer(
                model_path=args.model,
                scaler_path=args.scaler,
                broker=args.broker,
                topic=args.topic,
                max_messages=args.max_messages
            )
            time.sleep(3)  # Wait for consumer to connect
        
        # Start producer
        if args.mode in ['both', 'producer']:
            print("  Starting Producer...")
            runner.start_producer(
                csv_path=args.csv,
                rate=args.rate,
                duration=args.duration,
                broker=args.broker,
                topic=args.topic,
                loop=args.loop
            )
        
        # Wait for completion
        runner.wait()
        
    except KeyboardInterrupt:
        pass
    finally:
        runner.stop()
        print("\n  ✅ Pipeline stopped\n")


if __name__ == '__main__':
    main()
