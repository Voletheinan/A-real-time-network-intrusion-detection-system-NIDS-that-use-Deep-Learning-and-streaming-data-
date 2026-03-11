"""
Consumer Module for NIDS Streaming
"""

try:
    from .kafka_consumer import NIDSKafkaConsumer
except ImportError:
    NIDSKafkaConsumer = None

try:
    from .ai_consumer import AIModelConsumer
except ImportError:
    AIModelConsumer = None

__all__ = ['NIDSKafkaConsumer', 'AIModelConsumer']
