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
]
