"""
Kafka Configuration
Configuration settings for Kafka streaming
"""

from dataclasses import dataclass
from typing import List, Optional
import json
import os


@dataclass
class KafkaConfig:
    """Configuration class for Kafka streaming"""
    
    # Kafka broker settings
    bootstrap_servers: List[str] = None
    
    # Topics
    raw_traffic_topic: str = "network-traffic-raw"
    predictions_topic: str = "network-traffic-predictions"
    alerts_topic: str = "network-alerts"
    
    # Consumer settings
    consumer_group_id: str = "nids-consumer-group"
    auto_offset_reset: str = "latest"
    enable_auto_commit: bool = True
    max_poll_records: int = 500
    session_timeout_ms: int = 30000
    
    # Producer settings
    acks: str = "all"
    retries: int = 3
    batch_size: int = 16384
    linger_ms: int = 10
    buffer_memory: int = 33554432
    
    # Serialization
    key_serializer: str = "org.apache.kafka.common.serialization.StringSerializer"
    value_serializer: str = "org.apache.kafka.common.serialization.StringSerializer"
    
    # Security (optional)
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: Optional[str] = None
    sasl_username: Optional[str] = None
    sasl_password: Optional[str] = None
    
    def __post_init__(self):
        """Set default values"""
        if self.bootstrap_servers is None:
            self.bootstrap_servers = ["localhost:9092"]
    
    def get_producer_config(self) -> dict:
        """Get Kafka producer configuration"""
        config = {
            'bootstrap_servers': self.bootstrap_servers,
            'acks': self.acks,
            'retries': self.retries,
            'batch_size': self.batch_size,
            'linger_ms': self.linger_ms,
            'buffer_memory': self.buffer_memory
        }
        
        if self.security_protocol != "PLAINTEXT":
            config['security_protocol'] = self.security_protocol
            if self.sasl_mechanism:
                config['sasl_mechanism'] = self.sasl_mechanism
                config['sasl_plain_username'] = self.sasl_username
                config['sasl_plain_password'] = self.sasl_password
        
        return config
    
    def get_consumer_config(self) -> dict:
        """Get Kafka consumer configuration"""
        config = {
            'bootstrap_servers': self.bootstrap_servers,
            'group_id': self.consumer_group_id,
            'auto_offset_reset': self.auto_offset_reset,
            'enable_auto_commit': self.enable_auto_commit,
            'max_poll_records': self.max_poll_records,
            'session_timeout_ms': self.session_timeout_ms
        }
        
        if self.security_protocol != "PLAINTEXT":
            config['security_protocol'] = self.security_protocol
            if self.sasl_mechanism:
                config['sasl_mechanism'] = self.sasl_mechanism
                config['sasl_plain_username'] = self.sasl_username
                config['sasl_plain_password'] = self.sasl_password
        
        return config
    
    def to_dict(self) -> dict:
        """Convert config to dictionary"""
        return {
            'bootstrap_servers': self.bootstrap_servers,
            'raw_traffic_topic': self.raw_traffic_topic,
            'predictions_topic': self.predictions_topic,
            'alerts_topic': self.alerts_topic,
            'consumer_group_id': self.consumer_group_id,
            'auto_offset_reset': self.auto_offset_reset,
            'security_protocol': self.security_protocol
        }
    
    def save(self, filepath: str) -> None:
        """Save configuration to JSON file"""
        os.makedirs(os.path.dirname(filepath) if os.path.dirname(filepath) else '.', exist_ok=True)
        with open(filepath, 'w') as f:
            json.dump(self.to_dict(), f, indent=2)
        print(f"Kafka config saved to {filepath}")
    
    @classmethod
    def load(cls, filepath: str) -> 'KafkaConfig':
        """Load configuration from JSON file"""
        with open(filepath, 'r') as f:
            config_dict = json.load(f)
        return cls(**config_dict)
    
    @classmethod
    def from_env(cls) -> 'KafkaConfig':
        """Create config from environment variables"""
        return cls(
            bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092').split(','),
            raw_traffic_topic=os.getenv('KAFKA_RAW_TOPIC', 'network-traffic-raw'),
            predictions_topic=os.getenv('KAFKA_PREDICTIONS_TOPIC', 'network-traffic-predictions'),
            alerts_topic=os.getenv('KAFKA_ALERTS_TOPIC', 'network-alerts'),
            consumer_group_id=os.getenv('KAFKA_CONSUMER_GROUP', 'nids-consumer-group'),
            security_protocol=os.getenv('KAFKA_SECURITY_PROTOCOL', 'PLAINTEXT')
        )


# Default configurations
DEFAULT_KAFKA_CONFIG = KafkaConfig()

DOCKER_KAFKA_CONFIG = KafkaConfig(
    bootstrap_servers=["kafka:29092"]
)


if __name__ == "__main__":
    config = KafkaConfig()
    print("Kafka Configuration:")
    print(json.dumps(config.to_dict(), indent=2))
