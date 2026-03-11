"""
Kafka Producer for NIDS
Produces network traffic data to Kafka topics
"""

import json
import time
from typing import Dict, List, Optional, Callable
from datetime import datetime
import logging

from kafka import KafkaProducer
from kafka.errors import KafkaError

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import KafkaConfig


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class NIDSKafkaProducer:
    """Kafka Producer for sending network traffic data"""
    
    def __init__(self, config: Optional[KafkaConfig] = None):
        """
        Initialize Kafka Producer
        
        Args:
            config: Kafka configuration object
        """
        self.config = config or KafkaConfig()
        self.producer = None
        self.message_count = 0
        self.error_count = 0
        
        self._connect()
    
    def _connect(self) -> None:
        """Establish connection to Kafka broker"""
        try:
            producer_config = self.config.get_producer_config()
            
            self.producer = KafkaProducer(
                **producer_config,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None
            )
            
            logger.info(f"Connected to Kafka broker: {self.config.bootstrap_servers}")
        except KafkaError as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            raise
    
    def send(self, topic: str, message: Dict, key: Optional[str] = None,
             callback: Optional[Callable] = None) -> None:
        """
        Send a message to Kafka topic
        
        Args:
            topic: Target Kafka topic
            message: Message data as dictionary
            key: Optional message key
            callback: Optional callback function on success/failure
        """
        try:
            # Add metadata
            message['_metadata'] = {
                'timestamp': datetime.now().isoformat(),
                'producer_id': 'nids-producer',
                'message_id': self.message_count + 1
            }
            
            future = self.producer.send(topic, value=message, key=key)
            
            if callback:
                future.add_callback(lambda metadata: callback(True, metadata))
                future.add_errback(lambda exc: callback(False, exc))
            
            self.message_count += 1
            
        except KafkaError as e:
            logger.error(f"Error sending message: {e}")
            self.error_count += 1
            raise
    
    def send_traffic_data(self, traffic_data: Dict) -> None:
        """
        Send network traffic data to raw traffic topic
        
        Args:
            traffic_data: Network traffic features
        """
        self.send(
            topic=self.config.raw_traffic_topic,
            message=traffic_data,
            key=traffic_data.get('flow_id', str(self.message_count))
        )
    
    def send_batch(self, topic: str, messages: List[Dict]) -> int:
        """
        Send batch of messages to Kafka
        
        Args:
            topic: Target Kafka topic
            messages: List of messages to send
            
        Returns:
            Number of messages sent successfully
        """
        sent_count = 0
        
        for message in messages:
            try:
                self.send(topic, message)
                sent_count += 1
            except KafkaError as e:
                logger.error(f"Failed to send message in batch: {e}")
        
        # Ensure all messages are sent
        self.flush()
        
        logger.info(f"Sent {sent_count}/{len(messages)} messages to {topic}")
        return sent_count
    
    def send_prediction_result(self, flow_id: str, prediction: Dict) -> None:
        """
        Send prediction result to predictions topic
        
        Args:
            flow_id: Flow identifier
            prediction: Prediction result
        """
        message = {
            'flow_id': flow_id,
            'prediction': prediction
        }
        
        self.send(
            topic=self.config.predictions_topic,
            message=message,
            key=flow_id
        )
    
    def send_alert(self, alert_data: Dict) -> None:
        """
        Send alert to alerts topic
        
        Args:
            alert_data: Alert information
        """
        alert_data['alert_id'] = f"ALERT-{int(time.time() * 1000)}"
        
        self.send(
            topic=self.config.alerts_topic,
            message=alert_data,
            key=alert_data['alert_id']
        )
        
        logger.warning(f"Alert sent: {alert_data.get('message', 'Unknown alert')}")
    
    def flush(self, timeout: int = 30) -> None:
        """
        Flush all pending messages
        
        Args:
            timeout: Timeout in seconds
        """
        if self.producer:
            self.producer.flush(timeout=timeout)
    
    def close(self) -> None:
        """Close the producer connection"""
        if self.producer:
            self.flush()
            self.producer.close()
            logger.info(f"Producer closed. Total messages sent: {self.message_count}")
    
    def get_stats(self) -> Dict:
        """Get producer statistics"""
        return {
            'messages_sent': self.message_count,
            'errors': self.error_count,
            'success_rate': (self.message_count - self.error_count) / max(self.message_count, 1) * 100
        }
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


def main():
    """Main function for testing producer with LuFlow format"""
    config = KafkaConfig()
    
    # Import stream generator for test data
    try:
        from streaming.simulator.stream_generator import StreamGenerator
        generator = StreamGenerator()
        has_generator = True
    except ImportError:
        has_generator = False
        logger.warning("StreamGenerator not available, using basic test data")
    
    with NIDSKafkaProducer(config) as producer:
        print("\n" + "="*50)
        print("Testing NIDS Kafka Producer")
        print("="*50)
        
        if has_generator:
            # Use generator for realistic LuFlow data
            for i, traffic_data in enumerate(generator.stream_random(count=5, interval=0)):
                producer.send_traffic_data(traffic_data)
                traffic_type = traffic_data.get('_traffic_type', 'unknown')
                logger.info(f"Sent message {i + 1}: {traffic_type} traffic")
                time.sleep(0.5)
        else:
            # Basic LuFlow format test data
            for i in range(5):
                test_data = {
                    'flow_id': f'test-flow-{i}',
                    'timestamp': datetime.now().isoformat(),
                    'src_ip': 100 + i,
                    'dest_ip': 200 + i,
                    'src_port': 8080 + i,
                    'dest_port': 443,
                    'proto': 6,  # TCP
                    'time_start': time.time(),
                    'time_end': time.time() + 1.0,
                    'duration': 1.0,
                    'num_pkts_in': 10 * (i + 1),
                    'num_pkts_out': 8 * (i + 1),
                    'bytes_in': 1024 * (i + 1),
                    'bytes_out': 512 * (i + 1),
                    'avg_ipt': 0.001 * (i + 1),
                    'entropy': 2.5 + i * 0.1,
                    'total_entropy': 5.0 + i * 0.2,
                    '_traffic_type': 'benign',
                    '_label': 0,
                    '_simulated': True
                }
                
                producer.send_traffic_data(test_data)
                logger.info(f"Sent test message {i + 1}")
                time.sleep(0.5)
        
        stats = producer.get_stats()
        print(f"\nProducer stats:")
        print(f"  Messages sent: {stats['messages_sent']}")
        print(f"  Errors: {stats['errors']}")
        print(f"  Success rate: {stats['success_rate']:.1f}%")


if __name__ == "__main__":
    main()
