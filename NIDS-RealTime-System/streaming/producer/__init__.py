"""
Producer Module for NIDS Streaming
"""

try:
    from .kafka_producer import NIDSKafkaProducer
except ImportError:
    NIDSKafkaProducer = None

try:
    from .csv_producer import CSVKafkaProducer
except ImportError:
    CSVKafkaProducer = None

__all__ = ['NIDSKafkaProducer', 'CSVKafkaProducer']
