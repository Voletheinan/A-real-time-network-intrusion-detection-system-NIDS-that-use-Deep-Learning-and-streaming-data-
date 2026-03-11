"""
Stream Generator / Simulator for NIDS
Simulates network traffic data stream from dataset for real-time processing
"""

import json
import time
import random
from typing import Dict, List, Optional, Generator, Tuple
from datetime import datetime
import logging
import pandas as pd
import numpy as np
import argparse

import sys
import os

# Add parent directories to path
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STREAMING_DIR = os.path.dirname(SCRIPT_DIR)
PROJECT_DIR = os.path.dirname(STREAMING_DIR)
sys.path.insert(0, STREAMING_DIR)
sys.path.insert(0, PROJECT_DIR)

# Direct import from config module to avoid circular imports via __init__.py
from config import KafkaConfig

# Optional Kafka imports
try:
    from producer.kafka_producer import NIDSKafkaProducer
except ImportError:
    NIDSKafkaProducer = None

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# Feature configuration matching the trained model
FEATURE_COLUMNS = [
    'avg_ipt', 'bytes_in', 'bytes_out', 'dest_ip', 'dest_port',
    'entropy', 'num_pkts_in', 'num_pkts_out', 'proto', 'src_ip',
    'src_port', 'time_end', 'time_start', 'total_entropy', 'duration'
]

LABEL_MAPPING = {
    0: 'benign',
    1: 'malicious',
    2: 'outlier'
}

# Traffic patterns for different attack types
ATTACK_PATTERNS = {
    'benign': {
        'avg_ipt': (0.5, 2.0),
        'bytes_in': (100, 10000),
        'bytes_out': (100, 50000),
        'entropy': (3.0, 7.0),
        'num_pkts_in': (1, 50),
        'num_pkts_out': (1, 100),
        'duration': (0.1, 60.0)
    },
    'malicious_ddos': {
        'avg_ipt': (0.001, 0.1),
        'bytes_in': (10000, 1000000),
        'bytes_out': (40, 500),
        'entropy': (0.5, 2.0),
        'num_pkts_in': (1000, 100000),
        'num_pkts_out': (1, 10),
        'duration': (0.01, 5.0)
    },
    'malicious_portscan': {
        'avg_ipt': (0.01, 0.5),
        'bytes_in': (40, 200),
        'bytes_out': (40, 200),
        'entropy': (1.0, 3.0),
        'num_pkts_in': (1, 5),
        'num_pkts_out': (1, 5),
        'duration': (0.001, 1.0)
    },
    'malicious_bruteforce': {
        'avg_ipt': (0.1, 1.0),
        'bytes_in': (50, 500),
        'bytes_out': (100, 2000),
        'entropy': (2.0, 5.0),
        'num_pkts_in': (10, 100),
        'num_pkts_out': (10, 100),
        'duration': (1.0, 30.0)
    }
}


class StreamGenerator:
    """
    Simulates network traffic stream from dataset for real-time NIDS testing.
    Can stream from existing dataset or generate synthetic traffic.
    """
    
    def __init__(self, data_path: Optional[str] = None,
                 feature_names: Optional[List[str]] = None,
                 scaler_path: Optional[str] = None):
        """
        Initialize Stream Generator
        
        Args:
            data_path: Path to dataset CSV file
            feature_names: List of feature column names
            scaler_path: Path to fitted StandardScaler for normalizing synthetic data
        """
        self.data_path = data_path
        self.feature_names = feature_names or FEATURE_COLUMNS
        self.data: Optional[pd.DataFrame] = None
        self.current_index = 0
        self.scaler = None
        
        if scaler_path and os.path.exists(scaler_path):
            self._load_scaler(scaler_path)
        
        if data_path and os.path.exists(data_path):
            self.load_data(data_path)
    
    def _load_scaler(self, scaler_path: str) -> None:
        """Load fitted scaler for data normalization"""
        try:
            import joblib
            self.scaler = joblib.load(scaler_path)
            logger.info(f"Loaded scaler from {scaler_path}")
        except Exception as e:
            logger.warning(f"Could not load scaler: {e}")
    
    def load_data(self, data_path: str) -> None:
        """
        Load dataset for streaming simulation
        
        Args:
            data_path: Path to CSV file
        """
        logger.info(f"Loading data from {data_path}...")
        self.data = pd.read_csv(data_path)
        
        # Get feature columns (exclude label columns)
        available_features = [col for col in self.feature_names if col in self.data.columns]
        if not available_features:
            available_features = [col for col in self.data.columns 
                                  if col not in ['label', 'label_name']]
        
        self.feature_names = available_features
        logger.info(f"Loaded {len(self.data)} records with {len(self.feature_names)} features")
        
        # Log class distribution if labels exist
        if 'label' in self.data.columns:
            dist = self.data['label'].value_counts()
            logger.info(f"Class distribution:\n{dist}")
    
    def generate_synthetic_traffic(self, traffic_type: str = 'benign') -> Dict:
        """
        Generate synthetic network traffic based on LuFlow dataset features
        
        Args:
            traffic_type: Type of traffic - 'benign', 'malicious', or 'outlier'
            
        Returns:
            Dictionary of network traffic features matching LuFlow schema
        """
        # Map generic types to specific patterns
        if traffic_type == 'malicious':
            # Randomly select a malicious pattern
            pattern_key = random.choice(['malicious_ddos', 'malicious_portscan', 'malicious_bruteforce'])
            label = 1
        elif traffic_type == 'outlier':
            # Outlier uses benign base with noise
            pattern_key = 'benign'
            label = 2
        else:
            pattern_key = 'benign'
            label = 0
        
        pattern = ATTACK_PATTERNS.get(pattern_key, ATTACK_PATTERNS['benign'])
        
        # Generate timestamp-based features
        current_time = time.time()
        duration = random.uniform(*pattern['duration'])
        
        # Generate raw traffic data matching LuFlow features
        traffic = {
            'flow_id': f"flow-{int(current_time*1000)}-{random.randint(1000, 9999)}",
            'timestamp': datetime.now().isoformat(),
            
            # Source/Destination (encoded as integers for model input)
            'src_ip': random.randint(1, 255),  # Encoded IP
            'dest_ip': random.randint(1, 255),
            'src_port': random.randint(1024, 65535),
            'dest_port': random.choice([80, 443, 22, 21, 3389, 8080, 53]),  # Common ports
            'proto': random.choice([6, 17, 1]),  # 6=TCP, 17=UDP, 1=ICMP
            
            # Time features
            'time_start': current_time,
            'time_end': current_time + duration,
            'duration': duration,
            
            # Packet statistics
            'num_pkts_in': random.randint(*pattern['num_pkts_in']),
            'num_pkts_out': random.randint(*pattern['num_pkts_out']),
            'bytes_in': random.randint(*pattern['bytes_in']),
            'bytes_out': random.randint(*pattern['bytes_out']),
            
            # Flow characteristics
            'avg_ipt': random.uniform(*pattern['avg_ipt']),  # Inter-packet time
            'entropy': random.uniform(*pattern['entropy']),
            'total_entropy': random.uniform(pattern['entropy'][0]*2, pattern['entropy'][1]*3),
            
            # Metadata
            '_traffic_type': traffic_type,
            '_pattern': pattern_key,
            '_label': label,
            '_simulated': True
        }
        
        # Add noise for outliers to create anomalous but not clearly malicious patterns
        if traffic_type == 'outlier':
            traffic['bytes_in'] = int(traffic['bytes_in'] * random.uniform(0.1, 10))
            traffic['entropy'] = traffic['entropy'] * random.uniform(0.5, 1.5)
            traffic['avg_ipt'] = traffic['avg_ipt'] * random.uniform(0.1, 5)
        
        return traffic
    
    def _add_noise(self, value: float, noise_factor: float = 0.1) -> float:
        """Add random noise to a value"""
        noise = random.uniform(-noise_factor, noise_factor) * abs(value)
        return value + noise
    
    def get_feature_vector(self, traffic: Dict) -> np.ndarray:
        """
        Extract feature vector from traffic dict for model prediction
        
        Args:
            traffic: Traffic dictionary with all features
            
        Returns:
            Numpy array of features in correct order
        """
        features = []
        for col in FEATURE_COLUMNS:
            value = traffic.get(col, 0)
            features.append(float(value) if value is not None else 0.0)
        
        feature_array = np.array(features).reshape(1, -1)
        
        # Normalize if scaler is available
        if self.scaler is not None:
            try:
                feature_array = self.scaler.transform(feature_array)
            except Exception as e:
                logger.warning(f"Scaler transform failed: {e}")
        
        return feature_array
    
    def stream_from_data(self, shuffle: bool = True,
                         loop: bool = False) -> Generator[Dict, None, None]:
        """
        Generator that streams data from loaded dataset
        
        Args:
            shuffle: Whether to shuffle data
            loop: Whether to loop continuously
            
        Yields:
            Dictionary of network traffic features
        """
        if self.data is None:
            raise ValueError("No data loaded. Call load_data() first.")
        
        indices = self.data.index.tolist()
        if shuffle:
            random.shuffle(indices)
        
        while True:
            for idx in indices:
                row = self.data.loc[idx].to_dict()
                row['flow_id'] = f"flow-{idx}-{int(time.time()*1000)}"
                row['timestamp'] = datetime.now().isoformat()
                yield row
            
            if not loop:
                break
            
            if shuffle:
                random.shuffle(indices)
    
    def stream_random(self, count: Optional[int] = None,
                      malicious_ratio: float = 0.2,
                      outlier_ratio: float = 0.05,
                      interval: float = 0.1) -> Generator[Dict, None, None]:
        """
        Generator that streams synthetic traffic data
        
        Args:
            count: Number of records to generate (None = infinite)
            malicious_ratio: Ratio of malicious traffic (default 20%)
            outlier_ratio: Ratio of outlier traffic (default 5%)
            interval: Time between records in seconds
            
        Yields:
            Dictionary of network traffic features
        """
        generated = 0
        
        while count is None or generated < count:
            # Determine traffic type based on ratios
            rand_val = random.random()
            if rand_val < outlier_ratio:
                traffic_type = 'outlier'
            elif rand_val < (outlier_ratio + malicious_ratio):
                traffic_type = 'malicious'
            else:
                traffic_type = 'benign'
            
            yield self.generate_synthetic_traffic(traffic_type)
            generated += 1
            
            if interval > 0:
                time.sleep(interval)
    
    def stream_to_kafka(self, producer: NIDSKafkaProducer,
                        rate: float = 10.0,
                        duration: Optional[float] = None,
                        use_data: bool = True,
                        malicious_ratio: float = 0.2) -> None:
        """
        Stream data to Kafka
        
        Args:
            producer: Kafka producer instance
            rate: Messages per second
            duration: Duration in seconds (None = until interrupted)
            use_data: Use loaded data or generate synthetic
            malicious_ratio: Ratio of malicious traffic for synthetic mode
        """
        interval = 1.0 / rate
        start_time = time.time()
        sent = 0
        errors = 0
        
        logger.info(f"Starting stream to Kafka at {rate} msg/sec...")
        logger.info(f"Mode: {'Dataset' if use_data and self.data is not None else 'Synthetic'}")
        
        try:
            if use_data and self.data is not None:
                stream = self.stream_from_data(shuffle=True, loop=True)
            else:
                stream = self.stream_random(
                    malicious_ratio=malicious_ratio,
                    outlier_ratio=0.05,
                    interval=0
                )
            
            for traffic_data in stream:
                try:
                    producer.send_traffic_data(traffic_data)
                    sent += 1
                except Exception as e:
                    errors += 1
                    if errors <= 5:
                        logger.error(f"Send error: {e}")
                
                if sent % 100 == 0:
                    elapsed = time.time() - start_time
                    actual_rate = sent / elapsed if elapsed > 0 else 0
                    logger.info(f"Sent {sent} messages | Rate: {actual_rate:.1f}/s | Errors: {errors}")
                
                # Check duration
                if duration and (time.time() - start_time) >= duration:
                    logger.info(f"Duration reached: {duration}s")
                    break
                
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("Stream interrupted by user")
        
        elapsed = time.time() - start_time
        logger.info(f"Stream completed. Total sent: {sent} | Duration: {elapsed:.1f}s | Errors: {errors}")
    
    def save_sample(self, output_path: str, count: int = 1000,
                    malicious_ratio: float = 0.2) -> None:
        """
        Save sample stream data to JSON file
        
        Args:
            output_path: Path to save JSON file
            count: Number of samples to save
            malicious_ratio: Ratio of malicious traffic
        """
        samples = []
        
        for traffic in self.stream_random(count=count, malicious_ratio=malicious_ratio, interval=0):
            samples.append(traffic)
        
        # Count by type
        type_counts = {}
        for s in samples:
            t = s.get('_traffic_type', 'unknown')
            type_counts[t] = type_counts.get(t, 0) + 1
        
        with open(output_path, 'w') as f:
            json.dump(samples, f, indent=2, default=str)
        
        logger.info(f"Saved {count} samples to {output_path}")
        logger.info(f"Distribution: {type_counts}")
    
    def get_stats(self) -> Dict:
        """Get statistics about loaded data"""
        if self.data is None:
            return {'status': 'no_data_loaded'}
        
        stats = {
            'total_records': len(self.data),
            'features': len(self.feature_names),
            'feature_names': self.feature_names,
        }
        
        if 'label' in self.data.columns:
            stats['class_distribution'] = self.data['label'].value_counts().to_dict()
        
        return stats


def main():
    """Main function for testing stream generator"""
    import argparse
    
    parser = argparse.ArgumentParser(description='NIDS Stream Generator')
    parser.add_argument('--mode', choices=['test', 'sample', 'stream'], default='test',
                        help='Operation mode')
    parser.add_argument('--data', type=str, help='Path to CSV data file')
    parser.add_argument('--scaler', type=str, help='Path to fitted scaler')
    parser.add_argument('--count', type=int, default=10, help='Number of samples')
    parser.add_argument('--output', type=str, default='samples.json', help='Output file path')
    parser.add_argument('--malicious-ratio', type=float, default=0.2, help='Malicious traffic ratio')
    
    args = parser.parse_args()
    
    # Initialize generator
    generator = StreamGenerator(
        data_path=args.data,
        scaler_path=args.scaler
    )
    
    if args.mode == 'test':
        print("\n" + "="*60)
        print("NIDS Stream Generator - Test Mode")
        print("="*60)
        print(f"\nGenerating {args.count} traffic samples:")
        print("-" * 50)
        
        for i, traffic in enumerate(generator.stream_random(
            count=args.count, 
            malicious_ratio=args.malicious_ratio,
            interval=0.3
        )):
            traffic_type = traffic.get('_traffic_type', 'unknown')
            label = traffic.get('_label', -1)
            
            # Display with color indicators
            if traffic_type == 'benign':
                indicator = "🟢 BENIGN"
            elif traffic_type == 'malicious':
                indicator = "🔴 MALICIOUS"
            else:
                indicator = "🟡 OUTLIER"
            
            print(f"\n[{i+1}] {indicator} (label={label})")
            print(f"    Flow ID: {traffic['flow_id']}")
            print(f"    IP: {traffic['src_ip']}:{traffic['src_port']} -> {traffic['dest_ip']}:{traffic['dest_port']}")
            print(f"    Proto: {traffic['proto']}, Duration: {traffic['duration']:.4f}s")
            print(f"    Packets: in={traffic['num_pkts_in']}, out={traffic['num_pkts_out']}")
            print(f"    Bytes: in={traffic['bytes_in']}, out={traffic['bytes_out']}")
            print(f"    Entropy: {traffic['entropy']:.4f}, Avg IPT: {traffic['avg_ipt']:.6f}")
    
    elif args.mode == 'sample':
        generator.save_sample(args.output, count=args.count, malicious_ratio=args.malicious_ratio)
        print(f"Saved {args.count} samples to {args.output}")
    
    elif args.mode == 'stream':
        print("Streaming mode requires Kafka connection.")
        print("Use streaming pipeline with main.py instead.")


if __name__ == '__main__':
    main()


if __name__ == "__main__":
    main()
