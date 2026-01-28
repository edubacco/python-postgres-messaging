"""
Exception hierarchy for the messaging library.
"""


class MessagingError(Exception):
    """Base exception for all messaging errors."""


class MessagingConnectionError(MessagingError):
    """Raised when database connection fails."""


class QueueError(MessagingError):
    """Base exception for queue-related errors."""


class QueueNotFoundError(QueueError):
    """Raised when queue doesn't exist."""


class QueueFullError(QueueError):
    """Raised when queue has reached capacity."""


class MessageError(MessagingError):
    """Base exception for message-related errors."""


class MessageNotFoundError(MessageError):
    """Raised when message doesn't exist."""


class MessageProcessingError(MessageError):
    """Raised when message processing fails."""


class SerializationError(MessagingError):
    """Raised when message serialization/deserialization fails."""


class TransactionError(MessagingError):
    """Raised when transaction operation fails."""
