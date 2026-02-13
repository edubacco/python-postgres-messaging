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
        self._tasks: set[asyncio.Task[None]] = set()
        self._listen_connection: asyncpg.Connection | None = None
        self._listening_queues: dict[str, Callable[..., None]] = {}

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
            visibility_timeout: Override default visibility timeout

        Raises:
            QueueNotFoundError: If queue doesn't exist
        """
        if self._running:
            raise RuntimeError("Consumer is already running")

        self._running = True
        timeout = visibility_timeout or self._visibility_timeout

        try:
            # Acquire dedicated connection for LISTEN
            self._listen_connection = await self._pool.acquire()

            # Subscribe to queue notifications
            channel = f"queue:{queue}"

            def callback(*args: Any) -> None:
                pass

            await self._listen_connection.add_listener(channel, callback)
            self._listening_queues[channel] = callback

            # Semaphore to limit concurrent processing
            semaphore = asyncio.Semaphore(prefetch)

            # Process existing messages and wait for notifications
            while self._running:
                # Try to fetch and process available messages
                for _ in range(prefetch):
                    if not self._running:
                        break

                    message = await self._fetch_next_message(queue, timeout)
                    if message is None:
                        break  # No more messages available

                    # Process message concurrently
                    task = asyncio.create_task(
                        self._process_message_with_semaphore(message, handler, semaphore)
                    )
                    self._tasks.add(task)
                    task.add_done_callback(self._tasks.discard)

                # Wait for notification or timeout
                try:
                    await asyncio.wait_for(
                        self._wait_for_notification(),
                        timeout=1.0,  # Poll every second
                    )
                except TimeoutError:
                    continue  # Check for new messages anyway

        finally:
            await self._cleanup()

    async def stop(self) -> None:
        """Gracefully stop consuming messages."""
        logger.info("Stopping consumer...")
        self._running = False

        # Wait for in-flight tasks to complete
        if self._tasks:
            logger.info(f"Waiting for {len(self._tasks)} tasks to complete...")
            await asyncio.gather(*self._tasks, return_exceptions=True)

        await self._cleanup()
        logger.info("Consumer stopped")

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

    async def _process_message_with_semaphore(
        self, message: Message, handler: MessageHandler, semaphore: asyncio.Semaphore
    ) -> None:
        """
        Process message with semaphore to limit concurrency.

        Args:
            message: Message to process
            handler: Handler function
            semaphore: Semaphore for concurrency control
        """
        async with semaphore:
            await self._process_message(message, handler)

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

    async def _wait_for_notification(self) -> None:
        """
        Wait for a notification on the LISTEN channel.

        This is a blocking call that completes when a notification arrives.
        """
        if self._listen_connection is None:
            return

        # Wait for any notification
        # The connection will wake up when pg_notify is called
        while self._running:
            # Sleep briefly and check if any notifications arrived
            await asyncio.sleep(0.1)
            # In practice, asyncpg handles notifications via callbacks
            # This is just to keep the loop alive
            break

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


# Functional helper for message filtering
def filter_messages(
    predicate: Callable[[Message], bool],
) -> Callable[[MessageHandler], MessageHandler]:
    """
    Create a message filter decorator.

    Args:
        predicate: Function that returns True if message should be processed

    Returns:
        Decorator that filters messages based on predicate

    Example:
        @filter_messages(lambda msg: msg.payload.get('type') == 'order')
        async def handle_orders(message: Message) -> None:
            ...
    """

    def decorator(handler: MessageHandler) -> MessageHandler:
        async def wrapped_handler(message: Message) -> None:
            if predicate(message):
                await handler(message)
            else:
                logger.debug(f"Message {message.id} filtered out")

        return wrapped_handler

    return decorator
