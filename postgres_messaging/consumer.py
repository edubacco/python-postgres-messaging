"""
Consumer implementation for processing messages from queues.
"""

import asyncio
import contextlib
import logging
from typing import TYPE_CHECKING, Any
from uuid import UUID

from .exceptions import MessageProcessingError
from .interfaces import Consumer
from .producer import _row_to_message

if TYPE_CHECKING:
    from collections.abc import Callable

    import asyncpg

    from .interfaces import Message, MessageHandler

logger = logging.getLogger(__name__)


class PostgresConsumer(Consumer):
    """
    Consumer implementation using PostgreSQL LISTEN/NOTIFY.

    Processes messages from queues with automatic retry and
    visibility timeout support.
    """

    def __init__(self, pool: asyncpg.Pool, *, max_retries: int = 3, visibility_timeout: int = 30):
        """
        Initialize consumer.

        Args:
            pool: Connection pool for database operations
            max_retries: Maximum processing attempts before dead-letter
            visibility_timeout: Seconds before message becomes visible again
        """
        self._pool = pool
        self._max_retries = max_retries
        self._visibility_timeout = visibility_timeout
        self._running = False
        self._listen_connection: asyncpg.Connection | None = None
        self._listening_queues: dict[str, Callable[..., None]] = {}
        self._notification_event: asyncio.Event | None = None

    async def consume(
        self,
        queue: str,
        handler: MessageHandler,
        *,
        visibility_timeout: int | None = None,
    ) -> None:
        """
        Start consuming messages from a queue.

        Args:
            queue: Source queue name
            handler: Async function to process messages
            visibility_timeout: Override default visibility timeout

        Raises:
            QueueNotFoundError: If queue doesn't exist
        """
        if self._running:
            raise RuntimeError("Consumer is already running")

        self._running = True
        timeout = visibility_timeout or self._visibility_timeout
        self._notification_event = asyncio.Event()

        try:
            # Acquire dedicated connection for LISTEN
            self._listen_connection = await self._pool.acquire()

            # Subscribe to queue notifications
            channel = f"queue:{queue}"

            def callback(*_: Any) -> None:
                if self._notification_event:
                    self._notification_event.set()

            await self._listen_connection.add_listener(channel, callback)
            self._listening_queues[channel] = callback

            # Process existing messages and wait for notifications
            while self._running:
                # Clear event at start of cycle
                self._notification_event.clear()

                # Try to fetch and process available messages
                messages_processed = 0
                while self._running:
                    message = await self._fetch_next_message(queue, timeout)
                    if message is None or not self._running:
                        break  # No more messages available or stopped

                    messages_processed += 1
                    # Process message sequentially
                    await self._process_message(message, handler)

                # Wait for notification or timeout
                if self._running and not self._notification_event.is_set():
                    # If we processed any messages, we should poll again soon
                    # but if no messages were found, we wait for a notification
                    wait_timeout = 0.1 if messages_processed > 0 else 1.0
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(
                            self._notification_event.wait(),
                            timeout=wait_timeout,
                        )

        finally:
            await self._cleanup()

    async def stop(self) -> None:
        """Gracefully stop consuming messages."""
        logger.info("Stopping consumer...")
        self._running = False
        if self._notification_event:
            self._notification_event.set()
        logger.info("Consumer stopped signal sent")

    async def _fetch_next_message(self, queue: str, visibility_timeout: int) -> Message | None:
        """
        Fetch and lock next available message from queue.

        Args:
            queue: Queue name
            visibility_timeout: Visibility timeout in seconds

        Returns:
            Message if available, None otherwise
        """
        query = "SELECT * FROM fetch_next_message($1, $2)"

        try:
            row = await self._pool.fetchrow(query, queue, visibility_timeout)
            if row is None:
                return None
            return _row_to_message(row)
        except Exception as e:
            logger.error(f"Error fetching message: {e}")
            return None

    async def _process_message(self, message: Message, handler: MessageHandler) -> None:
        """
        Process a single message with error handling.

        Args:
            message: Message to process
            handler: Handler function
        """
        try:
            logger.debug(f"Processing message {message.id} (attempt {message.attempt})")
            await handler(message)
            await self._complete_message(message)
            logger.debug(f"Completed message {message.id}")

        except Exception as e:
            logger.error(f"Error processing message {message.id}: {e}", exc_info=True)
            await self._fail_message(message, str(e))

    async def _complete_message(self, message: Message) -> None:
        """
        Mark message as completed.

        Args:
            message: Message that was successfully processed
        """
        query = "SELECT complete_message($1)"
        try:
            await self._pool.fetchval(query, UUID(message.id))
        except Exception as e:
            logger.error(f"Error completing message {message.id}: {e}")

    async def _fail_message(self, message: Message, error: str) -> None:
        """
        Mark message as failed with retry logic.

        Args:
            message: Message that failed processing
            error: Error description
        """
        query = "SELECT fail_message($1, $2, $3)"
        try:
            await self._pool.fetchval(query, UUID(message.id), error, self._max_retries)
        except Exception as e:
            logger.error(f"Error failing message {message.id}: {e}")

    async def _cleanup(self) -> None:
        """Release resources and close connections."""
        if self._listen_connection:
            try:
                # Remove all listeners before releasing the connection
                # This prevents asyncpg.InterfaceWarning
                for channel, callback in list(self._listening_queues.items()):
                    with contextlib.suppress(Exception):
                        await self._listen_connection.remove_listener(channel, callback)
                self._listening_queues.clear()

                await self._pool.release(self._listen_connection)
            except Exception as e:
                logger.error(f"Error releasing connection: {e}")
            finally:
                self._listen_connection = None
                self._notification_event = None


# Functional helper for creating message handlers with retry logic
def with_retry(
    handler: MessageHandler, *, max_attempts: int = 3, backoff_base: float = 1.0
) -> MessageHandler:
    """
    Wrap a handler with automatic retry logic.

    Args:
        handler: Original handler function
        max_attempts: Maximum retry attempts
        backoff_base: Base delay for exponential backoff

    Returns:
        Wrapped handler with retry logic
    """

    async def wrapped_handler(message: Message) -> None:
        last_error = None

        for attempt in range(max_attempts):
            try:
                await handler(message)
                return  # Success
            except Exception as e:
                last_error = e
                if attempt < max_attempts - 1:
                    delay = backoff_base * (2**attempt)
                    logger.warning(
                        f"Handler failed (attempt {attempt + 1}/{max_attempts}), "
                        f"retrying in {delay}s: {e}"
                    )
                    await asyncio.sleep(delay)

        # All attempts failed
        raise MessageProcessingError(
            f"Handler failed after {max_attempts} attempts: {last_error}"
        ) from last_error

    return wrapped_handler
