"""
Exception hierarchy for the messaging library.
"""


class MessagingError(Exception):
    """Base exception for all messaging errors."""
    pass


class ConnectionError(MessagingError):
    """Raised when database connection fails."""
    pass


class QueueError(MessagingError):
    """Base exception for queue-related errors."""
    pass


class QueueNotFoundError(QueueError):
    """Raised when queue doesn't exist."""
    pass


class QueueFullError(QueueError):
    """Raised when queue has reached capacity."""
    pass


class MessageError(MessagingError):
    """Base exception for message-related errors."""
    pass


class MessageNotFoundError(MessageError):
    """Raised when message doesn't exist."""
    pass


class MessageProcessingError(MessageError):
    """Raised when message processing fails."""
    pass


class SerializationError(MessagingError):
    """Raised when message serialization/deserialization fails."""
    pass


class TransactionError(MessagingError):
    """Raised when transaction operation fails."""
    pass
