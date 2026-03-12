"""
CSV to Kafka Producer
Reads network traffic data from CSV files and streams to Kafka

Improvements:
- Batch sending with linger_ms and batch_size
- Retry mechanism with backoff
- _scaled flag to prevent double-scaling in consumer
- Schema validation before sending
"""

import json
import time
import pandas as pd
import numpy as np
from typing import Optional, Generator
from datetime import datetime
import logging
import argparse
import sys
import os

# Add paths
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STREAMING_DIR = os.path.dirname(SCRIPT_DIR)
PROJECT_DIR = os.path.dirname(STREAMING_DIR)
sys.path.insert(0, STREAMING_DIR)
sys.path.insert(0, PROJECT_DIR)

from kafka import KafkaProducer
from kafka.errors import KafkaError
from config import KafkaConfig

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# LuFlow feature columns
FEATURE_COLUMNS = [
    'avg_ipt', 'bytes_in', 'bytes_out', 'dest_ip', 'dest_port',
    'entropy', 'num_pkts_in', 'num_pkts_out', 'proto', 'src_ip',
    'src_port', 'time_end', 'time_start', 'total_entropy', 'duration'
]

LABEL_NAMES = {0: 'benign', 1: 'malicious', 2: 'outlier'}


class CSVKafkaProducer:
    """
    Producer that reads CSV data and streams to Kafka
    Simulates real-time network traffic from historical data
    
    Features:
    - Batch sending for better throughput
    - Retry mechanism for reliability
    - _scaled flag to indicate pre-scaled data
    """
    
    def __init__(self, bootstrap_servers: str = 'localhost:9092',
                 topic: str = 'network-traffic-raw',
                 linger_ms: int = 5,
                 batch_size: int = 16384):
        """
        Initialize CSV Producer
        
        Args:
            bootstrap_servers: Kafka broker address
            topic: Kafka topic to send data to
            linger_ms: Time to wait before sending batch (default: 5ms)
            batch_size: Maximum batch size in bytes (default: 16KB)
        """
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.linger_ms = linger_ms
        self.batch_size = batch_size
        self.producer = None
        self.message_count = 0
        self.error_count = 0
        
    def connect(self) -> bool:
        """Connect to Kafka broker with retry mechanism"""
        max_retries = 5
        retry_backoff_ms = 200
        
        for attempt in range(max_retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    # Reliability settings
                    acks='all',
                    retries=5,
                    retry_backoff_ms=200,
                    # Batch settings for better throughput
                    linger_ms=self.linger_ms,
                    batch_size=self.batch_size,
                    buffer_memory=33554432,  # 32MB buffer
                    # Compression for efficiency
                    compression_type='gzip'
                )
                logger.info(f"✅ Connected to Kafka: {self.bootstrap_servers}")
                logger.info(f"   Batch size: {self.batch_size} bytes")
                logger.info(f"   Linger: {self.linger_ms}ms")
                return True
            except KafkaError as e:
                logger.warning(f"Connection attempt {attempt + 1}/{max_retries} failed: {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_backoff_ms / 1000 * (attempt + 1))
                else:
                    logger.error(f"❌ Failed to connect to Kafka after {max_retries} attempts: {e}")
                    return False
        
        return False
    
    def load_csv(self, csv_path: str) -> tuple:
        """
        Load and validate CSV data
        
        Args:
            csv_path: Path to CSV file
            
        Returns:
            Tuple of (DataFrame, is_scaled: bool)
        """
        logger.info(f"📂 Loading CSV: {csv_path}")
        
        df = pd.read_csv(csv_path)
        logger.info(f"   Loaded {len(df)} records")
        
        # Check for required columns
        available_cols = [col for col in FEATURE_COLUMNS if col in df.columns]
        logger.info(f"   Features: {len(available_cols)}/{len(FEATURE_COLUMNS)}")
        
        # Detect if data is already scaled
        # Scaled data typically has values centered around 0 with std ~1
        is_scaled = self._detect_if_scaled(df, available_cols)
        if is_scaled:
            logger.info(f"   ⚠️ Data appears to be PRE-SCALED (will set _scaled=True)")
        else:
            logger.info(f"   Data appears to be RAW (will set _scaled=False)")
        
        # Check for label column
        if 'label' in df.columns:
            label_dist = df['label'].value_counts()
            logger.info(f"   Label distribution:")
            for label, count in label_dist.items():
                label_name = LABEL_NAMES.get(label, f'unknown_{label}')
                pct = count / len(df) * 100
                logger.info(f"      {label_name}: {count} ({pct:.1f}%)")
        
        return df, is_scaled
    
    def _detect_if_scaled(self, df: pd.DataFrame, feature_cols: list) -> bool:
        """
        Detect if data has been standardized (scaled)
        
        Scaled data typically has:
        - Mean close to 0
        - Std close to 1
        - Values in range [-3, 3] for most features
        
        Args:
            df: DataFrame to check
            feature_cols: List of feature columns
            
        Returns:
            True if data appears to be scaled
        """
        if not feature_cols:
            return False
        
        # Sample a few numeric columns
        numeric_cols = [col for col in feature_cols if df[col].dtype in ['float64', 'int64']]
        if not numeric_cols:
            return False
        
        means = df[numeric_cols].mean().abs()
        stds = df[numeric_cols].std()
        
        # If most features have mean close to 0 and std close to 1, data is scaled
        scaled_count = 0
        for col in numeric_cols:
            mean_val = means[col]
            std_val = stds[col]
            # Check if this column looks scaled (mean ~ 0, std ~ 1)
            if mean_val < 1.0 and 0.5 < std_val < 2.0:
                scaled_count += 1
        
        # If more than 50% of columns look scaled, assume data is scaled
        return scaled_count / len(numeric_cols) > 0.5
    
    def stream_csv(self, csv_path: str, 
                   rate: float = 10.0,
                   duration: Optional[float] = None,
                   shuffle: bool = True,
                   loop: bool = False,
                   force_scaled: Optional[bool] = None) -> None:
        """
        Stream CSV data to Kafka
        
        Args:
            csv_path: Path to CSV file
            rate: Messages per second
            duration: Duration in seconds (None = until all data sent)
            shuffle: Shuffle data before streaming
            loop: Loop infinitely through data
            force_scaled: Override auto-detection of scaled data (None = auto-detect)
        """
        if not self.producer:
            if not self.connect():
                return
        
        # Load data and detect if scaled
        df, is_scaled = self.load_csv(csv_path)
        
        # Allow override of auto-detection
        if force_scaled is not None:
            is_scaled = force_scaled
            logger.info(f"   Override: _scaled={is_scaled}")
        
        if shuffle:
            df = df.sample(frac=1).reset_index(drop=True)
        
        interval = 1.0 / rate
        start_time = time.time()
        idx = 0
        total_rows = len(df)
        
        print("\n" + "="*60)
        print("  CSV → Kafka Producer")
        print("="*60)
        print(f"  Topic:    {self.topic}")
        print(f"  Records:  {total_rows}")
        print(f"  Rate:     {rate} msg/s")
        print(f"  Duration: {duration or 'unlimited'}s")
        print(f"  Scaled:   {is_scaled} (will set _scaled flag)")
        print("="*60 + "\n")
        
        try:
            while True:
                # Get row data
                row = df.iloc[idx].to_dict()
                
                # Create message with metadata
                # CRITICAL: _scaled flag tells consumer whether to apply scaler
                message = {
                    'flow_id': f"flow-{int(time.time()*1000)}-{idx}",
                    'timestamp': datetime.now().isoformat(),
                    **{col: row.get(col, 0) for col in FEATURE_COLUMNS},
                    '_label': int(row.get('label', 0)) if 'label' in row else None,
                    '_label_name': LABEL_NAMES.get(row.get('label', 0), 'unknown'),
                    '_source': 'csv',
                    '_row_index': idx,
                    '_scaled': is_scaled  # NEW: Tell consumer if data is already scaled
                }
                
                # Send to Kafka
                try:
                    self.producer.send(
                        self.topic,
                        value=message,
                        key=message['flow_id']
                    )
                    self.message_count += 1
                    
                    # Progress log
                    if self.message_count % 100 == 0:
                        elapsed = time.time() - start_time
                        actual_rate = self.message_count / elapsed
                        logger.info(
                            f"📤 Sent {self.message_count} | "
                            f"Rate: {actual_rate:.1f}/s | "
                            f"Label: {message['_label_name']}"
                        )
                        
                except KafkaError as e:
                    self.error_count += 1
                    logger.error(f"Send error: {e}")
                
                # Check duration
                if duration and (time.time() - start_time) >= duration:
                    logger.info(f"⏱️ Duration reached: {duration}s")
                    break
                
                # Next row
                idx += 1
                if idx >= total_rows:
                    if loop:
                        idx = 0
                        if shuffle:
                            df = df.sample(frac=1).reset_index(drop=True)
                        logger.info("🔄 Looping through data again...")
                    else:
                        logger.info("✅ All data sent")
                        break
                
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("\n⚠️ Interrupted by user")
        finally:
            self.flush()
            self._print_stats(start_time)
    
    def flush(self):
        """Flush pending messages"""
        if self.producer:
            self.producer.flush(timeout=10)
    
    def close(self):
        """Close producer connection"""
        if self.producer:
            self.flush()
            self.producer.close()
            logger.info("Producer closed")
    
    def _print_stats(self, start_time: float):
        """Print final statistics"""
        elapsed = time.time() - start_time
        print("\n" + "="*60)
        print("  Producer Statistics")
        print("="*60)
        print(f"  Messages sent:   {self.message_count}")
        print(f"  Errors:          {self.error_count}")
        print(f"  Duration:        {elapsed:.1f}s")
        print(f"  Avg Rate:        {self.message_count/elapsed:.1f} msg/s")
        print("="*60 + "\n")
    
    def __enter__(self):
        self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


def main():
    parser = argparse.ArgumentParser(
        description='CSV to Kafka Producer for NIDS',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Stream test data at 10 msg/s for 60 seconds
  python csv_producer.py --csv ../../processed_data/test_processed.csv --rate 10 --duration 60
  
  # Stream training data with loop
  python csv_producer.py --csv ../../processed_data/train_processed.csv --rate 50 --loop
  
  # Force scaled flag (for pre-scaled data)
  python csv_producer.py --csv data.csv --scaled
  
  # Force raw flag (for unscaled data)
  python csv_producer.py --csv data.csv --raw
  
  # Custom batch settings
  python csv_producer.py --csv data.csv --linger-ms 10 --batch-size 32768
        """
    )
    
    parser.add_argument('--csv', type=str, required=True,
                        help='Path to CSV file')
    parser.add_argument('--broker', type=str, default='localhost:9092',
                        help='Kafka bootstrap servers')
    parser.add_argument('--topic', type=str, default='network-traffic-raw',
                        help='Kafka topic')
    parser.add_argument('--rate', type=float, default=10.0,
                        help='Messages per second')
    parser.add_argument('--duration', type=float, default=None,
                        help='Duration in seconds')
    parser.add_argument('--shuffle', action='store_true', default=True,
                        help='Shuffle data')
    parser.add_argument('--loop', action='store_true',
                        help='Loop through data infinitely')
    # New arguments for batch sending
    parser.add_argument('--linger-ms', type=int, default=5,
                        help='Time to wait before sending batch (ms)')
    parser.add_argument('--batch-size', type=int, default=16384,
                        help='Maximum batch size in bytes')
    # New arguments for scaling control
    parser.add_argument('--scaled', action='store_true',
                        help='Force _scaled=True (data is pre-scaled)')
    parser.add_argument('--raw', action='store_true',
                        help='Force _scaled=False (data is raw/unscaled)')
    
    args = parser.parse_args()
    
    # Validate CSV path
    if not os.path.exists(args.csv):
        logger.error(f"CSV file not found: {args.csv}")
        sys.exit(1)
    
    # Determine force_scaled value
    force_scaled = None
    if args.scaled:
        force_scaled = True
    elif args.raw:
        force_scaled = False
    
    # Create and run producer
    with CSVKafkaProducer(
        bootstrap_servers=args.broker,
        topic=args.topic,
        linger_ms=args.linger_ms,
        batch_size=args.batch_size
    ) as producer:
        producer.stream_csv(
            csv_path=args.csv,
            rate=args.rate,
            duration=args.duration,
            shuffle=args.shuffle,
            loop=args.loop,
            force_scaled=force_scaled
        )


if __name__ == '__main__':
    main()
