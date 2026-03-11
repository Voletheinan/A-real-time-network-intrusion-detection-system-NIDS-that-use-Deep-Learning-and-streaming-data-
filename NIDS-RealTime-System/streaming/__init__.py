"""
Streaming Module for NIDS
Kafka producer, consumer, and stream simulation
"""

from .config import KafkaConfig
from .simulator.stream_generator import StreamGenerator, FEATURE_COLUMNS, LABEL_MAPPING

# Optional imports - may fail if kafka-python is not installed
try:
    from .producer.kafka_producer import NIDSKafkaProducer
    from .consumer.kafka_consumer import NIDSKafkaConsumer
except ImportError:
    NIDSKafkaProducer = None
    NIDSKafkaConsumer = None

__all__ = [
    'KafkaConfig',
    'NIDSKafkaProducer', 
    'NIDSKafkaConsumer',
    'StreamGenerator',
    'FEATURE_COLUMNS',
    'LABEL_MAPPING'
]
