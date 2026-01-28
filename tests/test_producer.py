"""
Tests for the Producer implementation.
"""

import pytest
from unittest.mock import AsyncMock, MagicMock
from datetime import datetime
from uuid import uuid4

import asyncpg

from postgres_messaging.producer import PostgresProducer, _row_to_message
from postgres_messaging.interfaces import Message, MessageStatus
from postgres_messaging.exceptions import SerializationError, QueueNotFoundError


class TestPostgresProducer:
    """Tests for PostgresProducer class."""

    @pytest.mark.asyncio
    async def test_send_message_success(self, mock_pool, sample_message_dict):
        """Test successfully sending a message."""
        # Setup mock
        mock_pool.fetchrow = AsyncMock(return_value=sample_message_dict)

        producer = PostgresProducer(mock_pool)

        # Send message
        result = await producer.send(
            queue="test_queue",
            payload={"action": "test", "data": 42}
        )

        # Verify result
        assert isinstance(result, Message)
        assert result.queue == "test_queue"
        assert result.status == MessageStatus.PENDING

        # Verify database call
        mock_pool.fetchrow.assert_called_once()
        call_args = mock_pool.fetchrow.call_args[0]
        assert "INSERT INTO messages" in call_args[0]
        assert call_args[1] == "test_queue"

    @pytest.mark.asyncio
    async def test_send_message_with_delay(self, mock_pool, sample_message_dict):
        """Test sending message with delay."""
        mock_pool.fetchrow = AsyncMock(return_value=sample_message_dict)

        producer = PostgresProducer(mock_pool)

        result = await producer.send(
            queue="test_queue",
            payload={"action": "test"},
            delay_seconds=300
        )

        assert isinstance(result, Message)
        mock_pool.fetchrow.assert_called_once()

    @pytest.mark.asyncio
    async def test_send_message_with_connection(self, mock_connection, sample_message_dict):
        """Test sending message using specific connection (transaction)."""
        mock_connection.fetchrow = AsyncMock(return_value=sample_message_dict)

        pool = AsyncMock()
        producer = PostgresProducer(pool, connection=mock_connection)

        result = await producer.send(
            queue="test_queue",
            payload={"action": "test"}
        )

        assert isinstance(result, Message)
        # Should use connection, not pool
        mock_connection.fetchrow.assert_called_once()
        pool.fetchrow.assert_not_called()

    @pytest.mark.asyncio
    async def test_send_message_invalid_payload_raises_error(self, mock_pool):
        """Test that invalid payload raises SerializationError."""
        producer = PostgresProducer(mock_pool)

        # Non-serializable payload
        with pytest.raises(SerializationError, match="Cannot serialize payload"):
            await producer.send(
                queue="test_queue",
                payload={"func": lambda x: x}
            )

    @pytest.mark.asyncio
    async def test_send_message_queue_not_found(self, mock_pool):
        """Test that non-existent queue raises QueueNotFoundError."""
        mock_pool.fetchrow = AsyncMock(
            side_effect=asyncpg.exceptions.ForeignKeyViolationError("queue not found")
        )

        producer = PostgresProducer(mock_pool)

        with pytest.raises(QueueNotFoundError, match="does not exist"):
            await producer.send(
                queue="nonexistent",
                payload={"action": "test"}
            )

    @pytest.mark.asyncio
    async def test_send_message_database_error(self, mock_pool):
        """Test handling of database errors."""
        mock_pool.fetchrow = AsyncMock(return_value=None)

        producer = PostgresProducer(mock_pool)

        with pytest.raises(RuntimeError, match="Failed to insert message"):
            await producer.send(
                queue="test_queue",
                payload={"action": "test"}
            )

    @pytest.mark.asyncio
    async def test_send_batch_success(self, mock_pool, sample_message_dict):
        """Test sending batch of messages."""
        # Return multiple rows
        mock_pool.fetch = AsyncMock(return_value=[
            sample_message_dict,
            {**sample_message_dict, 'id': uuid4()},
            {**sample_message_dict, 'id': uuid4()}
        ])

        producer = PostgresProducer(mock_pool)

        payloads = [
            {"action": "test1"},
            {"action": "test2"},
            {"action": "test3"}
        ]

        results = await producer.send_batch(
            queue="test_queue",
            payloads=payloads
        )

        assert len(results) == 3
        assert all(isinstance(msg, Message) for msg in results)
        mock_pool.fetch.assert_called_once()

    @pytest.mark.asyncio
    async def test_send_batch_empty_list(self, mock_pool):
        """Test sending empty batch returns empty list."""
        producer = PostgresProducer(mock_pool)

        results = await producer.send_batch(
            queue="test_queue",
            payloads=[]
        )

        assert results == []
        mock_pool.fetch.assert_not_called()

    @pytest.mark.asyncio
    async def test_send_batch_invalid_payload_raises_error(self, mock_pool):
        """Test that invalid payload in batch raises SerializationError."""
        producer = PostgresProducer(mock_pool)

        payloads = [
            {"action": "test1"},
            {"func": lambda x: x},  # Invalid
        ]

        with pytest.raises(SerializationError, match="Cannot serialize payload"):
            await producer.send_batch(
                queue="test_queue",
                payloads=payloads
            )

    @pytest.mark.asyncio
    async def test_send_batch_queue_not_found(self, mock_pool):
        """Test batch send with non-existent queue."""
        mock_pool.fetch = AsyncMock(
            side_effect=asyncpg.exceptions.ForeignKeyViolationError("queue not found")
        )

        producer = PostgresProducer(mock_pool)

        with pytest.raises(QueueNotFoundError):
            await producer.send_batch(
                queue="nonexistent",
                payloads=[{"action": "test"}]
            )


class TestRowToMessage:
    """Tests for _row_to_message helper function."""

    def test_row_to_message_conversion(self):
        """Test converting database row to Message."""
        row = {
            'id': uuid4(),
            'queue': 'test_queue',
            'payload': {'action': 'test', 'data': 42},
            'status': 'pending',
            'attempt': 0,
            'created_at': datetime.now(),
            'error': None
        }

        message = _row_to_message(row)

        assert isinstance(message, Message)
        assert message.queue == 'test_queue'
        assert message.payload == {'action': 'test', 'data': 42}
        assert message.status == MessageStatus.PENDING
        assert message.attempt == 0
        assert message.error is None

    def test_row_to_message_with_error(self):
        """Test converting row with error message."""
        row = {
            'id': uuid4(),
            'queue': 'test_queue',
            'payload': {'action': 'test'},
            'status': 'failed',
            'attempt': 3,
            'created_at': datetime.now(),
            'error': 'Something went wrong'
        }

        message = _row_to_message(row)

        assert message.status == MessageStatus.FAILED
        assert message.attempt == 3
        assert message.error == 'Something went wrong'

    def test_row_to_message_with_string_id(self):
        """Test converting row with string UUID."""
        message_id = "123e4567-e89b-12d3-a456-426614174000"
        row = {
            'id': message_id,
            'queue': 'test_queue',
            'payload': {'action': 'test'},
            'status': 'pending',
            'attempt': 0,
            'created_at': datetime.now(),
            'error': None
        }

        message = _row_to_message(row)

        assert message.id == message_id
