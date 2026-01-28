"""
PostgreSQL-based messaging library.

This package provides a simple, typed interface for building
message-driven applications using PostgreSQL as the broker.
"""

from .interfaces import (
    Message,
    MessageStatus,
    MessageHandler,
    Queue,
    Producer,
    Consumer,
    Broker,
    Transaction,
)
from .config import (
    DatabaseConfig,
    QueueConfig,
    BrokerConfig,
)
from .exceptions import (
    MessagingError,
    ConnectionError,
    QueueError,
    QueueNotFoundError,
    MessageError,
    MessageProcessingError,
    SerializationError,
    TransactionError,
)
from .producer import PostgresProducer
from .consumer import PostgresConsumer, with_retry, filter_messages
from .queue import PostgresQueue, create_queue_if_not_exists, list_queues
from .broker import (
    PostgresBroker,
    PostgresTransaction,
    create_broker,
    create_broker_from_url,
)

__version__ = "0.1.0"

__all__ = [
    # Core interfaces
    "Message",
    "MessageStatus",
    "MessageHandler",
    "Queue",
    "Producer",
    "Consumer",
    "Broker",
    "Transaction",
    # Configuration
    "DatabaseConfig",
    "QueueConfig",
    "BrokerConfig",
    # Exceptions
    "MessagingError",
    "ConnectionError",
    "QueueError",
    "QueueNotFoundError",
    "MessageError",
    "MessageProcessingError",
    "SerializationError",
    "TransactionError",
    # Implementations
    "PostgresProducer",
    "PostgresConsumer",
    "PostgresQueue",
    "PostgresBroker",
    "PostgresTransaction",
    # Utilities
    "with_retry",
    "filter_messages",
    "create_queue_if_not_exists",
    "list_queues",
    # Factory functions
    "create_broker",
    "create_broker_from_url",
]
