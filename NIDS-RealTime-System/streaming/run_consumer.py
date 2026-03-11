"""
Run Consumer Script
Starts the Kafka → AI Model consumer
"""

import subprocess
import sys
import os
import argparse

# Get paths
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.dirname(SCRIPT_DIR)
ROOT_DIR = os.path.dirname(PROJECT_DIR)

# Default paths
DEFAULT_MODEL = os.path.join(ROOT_DIR, 'Data', 'models', 'cnn_lstm_luflow.keras')
DEFAULT_SCALER = os.path.join(ROOT_DIR, 'processed_data', 'standard_scaler.joblib')


def main():
    parser = argparse.ArgumentParser(description='Run AI Model Consumer')
    parser.add_argument('--model', type=str, default=DEFAULT_MODEL,
                        help=f'Path to Keras model')
    parser.add_argument('--scaler', type=str, default=DEFAULT_SCALER,
                        help='Path to StandardScaler')
    parser.add_argument('--max-messages', type=int, default=None,
                        help='Maximum messages to process')
    parser.add_argument('--broker', type=str, default='localhost:9092',
                        help='Kafka broker')
    parser.add_argument('--topic', type=str, default='network-traffic-raw',
                        help='Kafka topic')
    parser.add_argument('--quiet', action='store_true',
                        help='Suppress verbose output')
    
    args = parser.parse_args()
    
    # Validate model path
    if not os.path.exists(args.model):
        print(f"⚠️ Model not found: {args.model}")
        print("   Running without AI predictions")
        args.model = None
    
    # Build command
    cmd = [
        sys.executable, '-m', 'streaming.consumer.ai_consumer',
        '--broker', args.broker,
        '--topic', args.topic
    ]
    
    if args.model:
        cmd.extend(['--model', args.model])
    if args.scaler and os.path.exists(args.scaler):
        cmd.extend(['--scaler', args.scaler])
    if args.max_messages:
        cmd.extend(['--max-messages', str(args.max_messages)])
    if args.quiet:
        cmd.append('--quiet')
    
    print(f"\n🧠 Starting AI Consumer...")
    print(f"   Model: {args.model or 'None'}")
    print(f"   Topic: {args.topic}\n")
    
    # Run from project directory
    os.chdir(PROJECT_DIR)
    subprocess.run(cmd)


if __name__ == '__main__':
    main()
