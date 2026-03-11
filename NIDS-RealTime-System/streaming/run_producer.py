"""
Run Producer Script
Starts the CSV → Kafka producer
"""

import subprocess
import sys
import os
import argparse

# Get paths
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.dirname(SCRIPT_DIR)
DATA_DIR = os.path.join(os.path.dirname(PROJECT_DIR), 'processed_data')

# Default CSV path
DEFAULT_CSV = os.path.join(DATA_DIR, 'test_processed.csv')


def main():
    parser = argparse.ArgumentParser(description='Run CSV to Kafka Producer')
    parser.add_argument('--csv', type=str, default=DEFAULT_CSV,
                        help=f'Path to CSV file (default: {DEFAULT_CSV})')
    parser.add_argument('--rate', type=float, default=10.0,
                        help='Messages per second')
    parser.add_argument('--duration', type=float, default=None,
                        help='Duration in seconds')
    parser.add_argument('--loop', action='store_true',
                        help='Loop through data')
    parser.add_argument('--broker', type=str, default='localhost:9092',
                        help='Kafka broker')
    parser.add_argument('--topic', type=str, default='network-traffic-raw',
                        help='Kafka topic')
    
    args = parser.parse_args()
    
    # Build command
    cmd = [
        sys.executable, '-m', 'streaming.producer.csv_producer',
        '--csv', args.csv,
        '--rate', str(args.rate),
        '--broker', args.broker,
        '--topic', args.topic
    ]
    
    if args.duration:
        cmd.extend(['--duration', str(args.duration)])
    if args.loop:
        cmd.append('--loop')
    
    print(f"\n🚀 Starting Producer...")
    print(f"   CSV: {args.csv}")
    print(f"   Rate: {args.rate} msg/s\n")
    
    # Run from project directory
    os.chdir(PROJECT_DIR)
    subprocess.run(cmd)


if __name__ == '__main__':
    main()
