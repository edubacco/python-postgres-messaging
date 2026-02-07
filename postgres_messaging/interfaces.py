"""
Core interfaces for the PostgreSQL messaging library.

This module defines the architectural contracts using Protocol classes
to keep the design flexible and testable.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any, Protocol, TypedDict, TypeVar

if TYPE_CHECKING:
    from datetime import datetime

# Type variables for generic types
T = TypeVar("T")
TMessage = TypeVar("TMessage", bound="Message")


class MessageStatus(Enum):
    """Message lifecycle states."""

    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD_LETTER = "dead_letter"


@dataclass(frozen=True)
class Message:
    """
    Immutable message representation.

    Attributes:
        id: Unique message identifier (assigned by broker)
        queue: Target queue name
        payload: Message content (JSON-serializable)
        created_at: Message creation timestamp
        status: Current message status
        attempt: Number of processing attempts
        error: Error message if failed
    """

    id: str | None
    queue: str
    payload: dict[str, Any]
    created_at: datetime
    status: MessageStatus
    attempt: int = 0
    error: str | None = None


# Handler type for message processing
MessageHandler = Callable[[Message], Awaitable[None]]


class QueueStats(TypedDict):
    pending: int
    processing: int
    completed: int
    failed: int
    dead_letter: int


class Queue(Protocol):
    """
    Queue abstraction for message organization.

    Queues are named channels where messages are persisted and
    delivered to consumers.
    """

    @property
    def name(self) -> str:
        """Queue identifier."""
        ...

    async def size(self) -> int:
        """Return number of pending messages in queue."""
        ...

    async def purge(self) -> int:
        """Remove all messages from queue. Returns count of removed messages."""
        ...

    async def stats(self) -> QueueStats:
        """Return statistics about the queue, including pending, processing, completed, failed, and dead letter message counts."""
        ...

    async def delete(self) -> bool:
        """Delete the queue and all its messages. Returns True if successful."""
        ...

    async def exists(self) -> bool:
        """Check if queue exists."""
        ...


class Producer(Protocol):
    """
    Message producer abstraction.

    Producers send messages to queues with transactional guarantees.
    """

    async def send(self, queue: str, payload: dict[str, Any], *, delay_seconds: int = 0) -> Message:
        """
        Send a message to a queue.

        Args:
            queue: Target queue name
            payload: Message content (must be JSON-serializable)
            delay_seconds: Optional delay before message becomes available

        Returns:
            The created message with assigned ID
        """
        ...

    async def send_batch(self, queue: str, payloads: list[dict[str, Any]]) -> list[Message]:
        """
        Send multiple messages atomically.

        Args:
            queue: Target queue name
            payloads: List of message contents

        Returns:
            List of created messages
        """
        ...


class Consumer(Protocol):
    """
    Message consumer abstraction.

    Consumers process messages from queues using LISTEN/NOTIFY
    for real-time delivery.
    """

    async def consume(
        self,
        queue: str,
        handler: MessageHandler,
        *,
        prefetch: int = 1,
        visibility_timeout: int | None = None,
    ) -> None:
        """
        Start consuming messages from a queue.

        Args:
            queue: Source queue name
            handler: Async function to process messages
            prefetch: Number of messages to process concurrently
            visibility_timeout: Seconds before message becomes visible again
        """
        ...

    async def stop(self) -> None:
        """Gracefully stop consuming messages."""
        ...


class Broker(Protocol):
    """
    Message broker abstraction.

    The broker manages the messaging infrastructure, including
    connection pooling, queue management, and message lifecycle.
    """

    async def connect(self) -> None:
        """Establish connection to PostgreSQL."""
        ...

    async def disconnect(self) -> None:
        """Close connection and cleanup resources."""
        ...

    def producer(self) -> Producer:
        """Create a message producer."""
        ...

    def consumer(self) -> Consumer:
        """Create a message consumer."""
        ...

    def queue(self, name: str) -> Queue:
        """Get queue handle by name."""
        ...

    async def create_queue(self, name: str) -> Queue:
        """Create a new queue if it doesn't exist."""
        ...


class Transaction(Protocol):
    """
    Transaction abstraction for atomic operations.

    Allows grouping multiple messaging operations with
    ACID guarantees.
    """

    async def __aenter__(self) -> Transaction:
        """Start transaction."""
        ...

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: object
    ) -> None:
        """Commit or rollback transaction."""
        ...

    def producer(self) -> Producer:
        """Get producer within transaction context."""
        ...
