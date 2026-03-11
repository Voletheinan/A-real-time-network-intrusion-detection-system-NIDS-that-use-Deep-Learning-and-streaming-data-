"""
Run Simulator Script
Generates synthetic network traffic and sends to Kafka
"""

import subprocess
import sys
import os
import argparse

# Get paths
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.dirname(SCRIPT_DIR)


def main():
    parser = argparse.ArgumentParser(description='Run Network Traffic Simulator')
    parser.add_argument('--mode', choices=['test', 'sample', 'stream'],
                        default='test', help='Operation mode')
    parser.add_argument('--count', type=int, default=10,
                        help='Number of samples')
    parser.add_argument('--rate', type=float, default=10.0,
                        help='Messages per second (stream mode)')
    parser.add_argument('--duration', type=float, default=None,
                        help='Duration in seconds (stream mode)')
    parser.add_argument('--malicious-ratio', type=float, default=0.2,
                        help='Ratio of malicious traffic')
    parser.add_argument('--output', type=str, default='samples.json',
                        help='Output file for sample mode')
    parser.add_argument('--broker', type=str, default='localhost:9092',
                        help='Kafka broker (stream mode)')
    parser.add_argument('--topic', type=str, default='network-traffic-raw',
                        help='Kafka topic (stream mode)')
    
    args = parser.parse_args()
    
    # Build command
    cmd = [
        sys.executable, '-m', 'streaming.simulator.stream_generator',
        '--mode', args.mode,
        '--count', str(args.count),
        '--malicious-ratio', str(args.malicious_ratio)
    ]
    
    if args.mode == 'sample':
        cmd.extend(['--output', args.output])
    
    print(f"\n🎯 Starting Simulator...")
    print(f"   Mode: {args.mode}")
    print(f"   Count: {args.count}")
    print(f"   Malicious ratio: {args.malicious_ratio*100:.0f}%\n")
    
    # Run from project directory
    os.chdir(PROJECT_DIR)
    subprocess.run(cmd)


if __name__ == '__main__':
    main()
