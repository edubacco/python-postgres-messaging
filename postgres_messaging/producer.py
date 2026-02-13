"""
Producer implementation for sending messages to queues.
"""

from datetime import UTC, datetime, timedelta
from textwrap import dedent
from typing import Any
from uuid import UUID

import asyncpg

from .exceptions import QueueNotFoundError, SerializationError
from .interfaces import Message, MessageStatus, Producer
from .serialization import deserialize_payload, serialize_payload


class PostgresProducer(Producer):
    """
    Producer implementation using PostgreSQL.

    Sends messages to queues with transactional guarantees.
    """

    def __init__(self, pool: asyncpg.Pool, *, connection: asyncpg.Connection | None = None):
        """
        Initialize producer.

        Args:
            pool: Connection pool for database operations
            connection: Optional specific connection (for transactions)
        """
        self._pool = pool
        self._connection = connection

    async def send(self, queue: str, payload: dict[str, Any], *, delay_seconds: int = 0) -> Message:
        """
        Send a message to a queue.

        Args:
            queue: Target queue name
            payload: Message content (must be JSON-serializable)
            delay_seconds: Optional delay before message becomes available (in seconds)

        Returns:
            The created message with assigned ID

        Raises:
            SerializationError: If payload is not JSON-serializable
            QueueNotFoundError: If queue doesn't exist
        """
        try:
            serialized_payload = serialize_payload(payload)
        except (TypeError, ValueError) as e:
            raise SerializationError(f"Cannot serialize payload: {e}") from e

        available_at = datetime.now(UTC)
        if delay_seconds > 0:
            available_at += timedelta(seconds=delay_seconds)

        query = dedent(
            """
            INSERT INTO postgres_messaging.messages (
                queue, payload, status, available_at, created_at
            )
            VALUES ($1, $2, $3, $4, NOW())
            RETURNING id, queue, payload, status, attempt, created_at, available_at, error
            """
        )

        conn = self._connection or self._pool

        try:
            row = await conn.fetchrow(
                query,
                queue,
                serialized_payload,
                MessageStatus.PENDING.value,
                available_at,
            )
        except asyncpg.exceptions.ForeignKeyViolationError as e:
            raise QueueNotFoundError(f"Queue '{queue}' does not exist") from e

        if row is None:
            raise RuntimeError("Failed to insert message")

        return _row_to_message(row)

    async def send_batch(self, queue: str, payloads: list[dict[str, Any]]) -> list[Message]:
        """
        Send multiple messages atomically.

        Args:
            queue: Target queue name
            payloads: List of message contents

        Returns:
            List of created messages

        Raises:
            SerializationError: If any payload is not JSON-serializable
            QueueNotFoundError: If queue doesn't exist
        """
        if not payloads:
            return []

        # Serialize all payloads first
        try:
            serialized_payloads = [serialize_payload(p) for p in payloads]
        except (TypeError, ValueError) as e:
            raise SerializationError(f"Cannot serialize payload: {e}") from e

        query = dedent(
            """
            INSERT INTO postgres_messaging.messages (
                queue, payload, status, created_at, available_at
            )
            SELECT $1, unnest($2::jsonb[]), $3, NOW(), NOW()
            RETURNING id, queue, payload, status, attempt, created_at, available_at, error
            """
        )

        conn = self._connection or self._pool

        try:
            rows = await conn.fetch(query, queue, serialized_payloads, MessageStatus.PENDING.value)
        except asyncpg.exceptions.ForeignKeyViolationError as e:
            raise QueueNotFoundError(f"Queue '{queue}' does not exist") from e

        return [_row_to_message(row) for row in rows]


def _row_to_message(row: asyncpg.Record) -> Message:
    """
    Convert database row to Message object.

    Args:
        row: Database row from messages table

    Returns:
        Immutable Message instance
    """
    return Message(
        id=str(row["id"]) if isinstance(row["id"], UUID) else row["id"],
        queue=row["queue"],
        payload=deserialize_payload(row["payload"]),
        status=MessageStatus(row["status"]),
        attempt=row["attempt"],
        created_at=row["created_at"],
        error=row.get("error"),
    )
