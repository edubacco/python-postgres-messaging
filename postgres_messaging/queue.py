"""
Queue implementation for managing message queues.
"""

import asyncpg

from .exceptions import QueueNotFoundError


class PostgresQueue:
    """
    Queue abstraction for message organization.

    Provides operations for queue management and statistics.
    """

    def __init__(self, pool: asyncpg.Pool, queue_name: str):
        """
        Initialize queue handle.

        Args:
            pool: Connection pool for database operations
            queue_name: Name of the queue
        """
        self._pool = pool
        self._name = queue_name

    @property
    def name(self) -> str:
        """Queue identifier."""
        return self._name

    async def size(self) -> int:
        """
        Return number of pending messages in queue.

        Returns:
            Count of messages in pending or failed state
        """
        query = """
            SELECT COUNT(*)
            FROM messages
            WHERE queue = $1
              AND status IN ('pending', 'failed')
              AND available_at <= NOW()
        """
        result = await self._pool.fetchval(query, self._name)
        return result or 0

    async def purge(self) -> int:
        """
        Remove all messages from queue.

        Returns:
            Count of removed messages

        Raises:
            QueueNotFoundError: If queue doesn't exist
        """
        query = "SELECT purge_queue($1)"
        try:
            result = await self._pool.fetchval(query, self._name)
            return result or 0
        except Exception as e:
            raise QueueNotFoundError(
                f"Error purging queue '{self._name}': {e}"
            ) from e

    async def stats(self) -> dict[str, int]:
        """
        Get detailed queue statistics.

        Returns:
            Dictionary with counts by status:
            - pending: Messages waiting to be processed
            - processing: Messages currently being processed
            - failed: Messages that failed and will be retried
            - completed: Successfully processed messages
            - dead_letter: Messages that exceeded max retries
        """
        query = "SELECT * FROM get_queue_stats($1)"
        row = await self._pool.fetchrow(query, self._name)

        if row is None:
            return {
                'pending': 0,
                'processing': 0,
                'failed': 0,
                'completed': 0,
                'dead_letter': 0
            }

        return {
            'pending': row['pending_count'] or 0,
            'processing': row['processing_count'] or 0,
            'failed': row['failed_count'] or 0,
            'completed': row['completed_count'] or 0,
            'dead_letter': row['dead_letter_count'] or 0
        }

    async def exists(self) -> bool:
        """
        Check if queue exists.

        Returns:
            True if queue exists in queues table
        """
        query = "SELECT EXISTS(SELECT 1 FROM queues WHERE name = $1)"
        result = await self._pool.fetchval(query, self._name)
        return bool(result)

    async def delete(self) -> bool:
        """
        Delete queue and all its messages.

        Returns:
            True if queue was deleted, False if it didn't exist
        """
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                # Delete all messages first
                await conn.execute(
                    "DELETE FROM messages WHERE queue = $1",
                    self._name
                )

                # Delete queue metadata
                result = await conn.execute(
                    "DELETE FROM queues WHERE name = $1",
                    self._name
                )

                # Check if any row was deleted
                return result.split()[-1] != '0'


# Functional helper for queue operations
async def create_queue_if_not_exists(
    pool: asyncpg.Pool,
    name: str,
    *,
    max_retries: int = 3,
    visibility_timeout: int = 30,
    dead_letter_queue: str | None = None
) -> PostgresQueue:
    """
    Create a queue if it doesn't exist.

    Args:
        pool: Database connection pool
        name: Queue name
        max_retries: Maximum processing attempts
        visibility_timeout: Default visibility timeout
        dead_letter_queue: Optional dead letter queue name

    Returns:
        Queue instance
    """
    query = """
        INSERT INTO queues (name, max_retries, visibility_timeout, dead_letter_queue)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (name) DO NOTHING
    """

    await pool.execute(
        query,
        name,
        max_retries,
        visibility_timeout,
        dead_letter_queue
    )

    return PostgresQueue(pool, name)


async def list_queues(pool: asyncpg.Pool) -> list[str]:
    """
    List all queue names.

    Args:
        pool: Database connection pool

    Returns:
        List of queue names
    """
    query = "SELECT name FROM queues ORDER BY created_at DESC"
    rows = await pool.fetch(query)
    return [row['name'] for row in rows]
