"""
PostgreSQL-based messaging library.

This package provides a simple, typed interface for building
message-driven applications using PostgreSQL as the broker.
"""

from .broker import (
    PostgresBroker,
    PostgresTransaction,
    create_broker,
    create_broker_from_url,
)
from .config import (
    BrokerConfig,
    DatabaseConfig,
    QueueConfig,
)
from .consumer import PostgresConsumer, filter_messages, with_retry
from .exceptions import (
    MessageError,
    MessageProcessingError,
    MessagingConnectionError,
    MessagingError,
    QueueError,
    QueueNotFoundError,
    SerializationError,
    TransactionError,
)
from .interfaces import (
    Broker,
    Consumer,
    Message,
    MessageHandler,
    MessageStatus,
    Producer,
    Queue,
    Transaction,
)
from .producer import PostgresProducer
from .queue import PostgresQueue, create_queue_if_not_exists, list_queues

__version__ = "0.1.0"

__all__ = [
    "Broker",
    "BrokerConfig",
    "Consumer",
    # Configuration
    "DatabaseConfig",
    # Core interfaces
    "Message",
    "MessageError",
    "MessageHandler",
    "MessageProcessingError",
    "MessageStatus",
    # Exceptions
    "MessagingConnectionError",
    "MessagingError",
    "PostgresBroker",
    "PostgresConsumer",
    # Implementations
    "PostgresProducer",
    "PostgresQueue",
    "PostgresTransaction",
    "Producer",
    "Queue",
    "QueueConfig",
    "QueueError",
    "QueueNotFoundError",
    "SerializationError",
    "Transaction",
    "TransactionError",
    # Factory functions
    "create_broker",
    "create_broker_from_url",
    "create_queue_if_not_exists",
    "filter_messages",
    "list_queues",
    # Utilities
    "with_retry",
]
