"""
Tests for the Consumer implementation.
"""

import asyncio
from unittest.mock import AsyncMock

import pytest

from postgres_messaging.consumer import PostgresConsumer
from postgres_messaging.interfaces import Message


class TestPostgresConsumer:
    """Tests for PostgresConsumer class."""

    @pytest.mark.asyncio
    async def test_consumer_initialization(self, mock_pool):
        """Test consumer initialization with default settings."""
        consumer = PostgresConsumer(mock_pool, visibility_timeout=60)

        assert consumer._pool == mock_pool
        assert consumer._visibility_timeout == 60
        assert consumer._running is False

    @pytest.mark.asyncio
    async def test_fetch_next_message_success(self, mock_pool, sample_message_dict):
        """Test fetching next message from queue."""
        mock_pool.fetchrow = AsyncMock(return_value=sample_message_dict)

        consumer = PostgresConsumer(mock_pool)
        message = await consumer._fetch_next_message("test_queue", 30)

        assert message is not None
        assert isinstance(message, Message)
        assert message.queue == "test_queue"

        mock_pool.fetchrow.assert_called_once()
        call_args = mock_pool.fetchrow.call_args[0]
        assert "fetch_next_message" in call_args[0]

    @pytest.mark.asyncio
    async def test_fetch_next_message_empty_queue(self, mock_pool):
        """Test fetching from empty queue returns None."""
        mock_pool.fetchrow = AsyncMock(return_value=None)

        consumer = PostgresConsumer(mock_pool)
        message = await consumer._fetch_next_message("test_queue", 30)

        assert message is None

    @pytest.mark.asyncio
    async def test_fetch_next_message_database_error(self, mock_pool):
        """Test handling database errors during fetch."""
        mock_pool.fetchrow = AsyncMock(side_effect=Exception("Database error"))

        consumer = PostgresConsumer(mock_pool)
        message = await consumer._fetch_next_message("test_queue", 30)

        # Should return None on error (logged internally)
        assert message is None

    @pytest.mark.asyncio
    async def test_complete_message_success(self, mock_pool, sample_message):
        """Test marking message as completed."""
        mock_pool.fetchval = AsyncMock(return_value=True)

        consumer = PostgresConsumer(mock_pool)
        await consumer._complete_message(sample_message)

        mock_pool.fetchval.assert_called_once()
        call_args = mock_pool.fetchval.call_args[0]
        assert "complete_message" in call_args[0]

    @pytest.mark.asyncio
    async def test_complete_message_database_error(self, mock_pool, sample_message):
        """Test handling errors when completing message."""
        mock_pool.fetchval = AsyncMock(side_effect=Exception("Database error"))

        consumer = PostgresConsumer(mock_pool)

        # Should not raise, just log error
        await consumer._complete_message(sample_message)

    @pytest.mark.asyncio
    async def test_fail_message_success(self, mock_pool, sample_message):
        """Test marking message as failed."""
        mock_pool.fetchval = AsyncMock(return_value=True)

        consumer = PostgresConsumer(mock_pool)
        await consumer._fail_message(sample_message, "Test error")

        mock_pool.fetchval.assert_called_once()
        call_args = mock_pool.fetchval.call_args[0]
        assert "fail_message" in call_args[0]
        # Should not pass max_retries anymore
        assert len(call_args) == 3  # query, uuid, error

    @pytest.mark.asyncio
    async def test_process_message_success(self, mock_pool, sample_message):
        """Test successfully processing a message."""
        mock_pool.fetchval = AsyncMock(return_value=True)

        consumer = PostgresConsumer(mock_pool)

        handler_called = False

        async def handler(message: Message) -> None:
            nonlocal handler_called
            handler_called = True
            assert message == sample_message

        await consumer._process_message(sample_message, handler)

        assert handler_called
        # Should call complete_message
        mock_pool.fetchval.assert_called_once()

    @pytest.mark.asyncio
    async def test_process_message_handler_failure(self, mock_pool, sample_message):
        """Test handling message processing failure."""
        mock_pool.fetchval = AsyncMock(return_value=True)

        consumer = PostgresConsumer(mock_pool)

        async def failing_handler(message: Message) -> None:
            raise Exception("Handler error")

        await consumer._process_message(sample_message, failing_handler)

        # Should call fail_message
        mock_pool.fetchval.assert_called_once()
        call_args = mock_pool.fetchval.call_args[0]
        assert "fail_message" in call_args[0]

    @pytest.mark.asyncio
    async def test_process_message_sequentially(self, mock_pool, sample_message):
        """Test processing multiple messages sequentially."""
        mock_pool.fetchrow = AsyncMock(
            side_effect=[
                {
                    "id": "00000000-0000-0000-0000-000000000001",
                    "queue": "test",
                    "payload": "{}",
                    "status": "pending",
                    "attempt": 1,
                    "created_at": None,
                    "available_at": None,
                    "error": None,
                },
                {
                    "id": "00000000-0000-0000-0000-000000000002",
                    "queue": "test",
                    "payload": "{}",
                    "status": "pending",
                    "attempt": 1,
                    "created_at": None,
                    "available_at": None,
                    "error": None,
                },
                None,  # First poll cycle finishes
                None,  # Second poll cycle (after wait) finishes
            ]
        )
        mock_pool.fetchval = AsyncMock(return_value=True)

        consumer = PostgresConsumer(mock_pool)

        async def handler(message: Message) -> None:
            pass

        # Mock the process_message method to avoid DB calls
        consumer._process_message = AsyncMock()  # type: ignore[method-assign]

        # Mock add_listener to avoid needing a connection
        mock_conn = AsyncMock()
        mock_pool.acquire = AsyncMock(return_value=mock_conn)

        # Stop consumer after some time to break the loop
        async def stop_later() -> None:
            await asyncio.sleep(0.2)
            await consumer.stop()

        await asyncio.gather(consumer.consume("test", handler), stop_later())

        # Check if _process_message was called twice
        assert consumer._process_message.call_count == 2

    @pytest.mark.asyncio
    async def test_stop_consumer(self, mock_pool):
        """Test stopping consumer gracefully."""
        consumer = PostgresConsumer(mock_pool)
        consumer._running = True

        await consumer.stop()
        assert consumer._running is False
