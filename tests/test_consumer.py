"""
Tests for the Consumer implementation.
"""

import pytest
import asyncio
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

from postgres_messaging.consumer import PostgresConsumer, with_retry, filter_messages
from postgres_messaging.interfaces import Message, MessageStatus
from postgres_messaging.exceptions import MessageProcessingError


class TestPostgresConsumer:
    """Tests for PostgresConsumer class."""

    @pytest.mark.asyncio
    async def test_consumer_initialization(self, mock_pool):
        """Test consumer initialization with default settings."""
        consumer = PostgresConsumer(mock_pool, max_retries=5, visibility_timeout=60)

        assert consumer._pool == mock_pool
        assert consumer._max_retries == 5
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
    async def test_stop_consumer(self, mock_pool):
        """Test stopping consumer gracefully."""
        consumer = PostgresConsumer(mock_pool)
        consumer._running = True

        # Create mock tasks
        task1 = AsyncMock()
        task2 = AsyncMock()
        consumer._tasks = {task1, task2}

        with patch('asyncio.gather', new=AsyncMock()) as mock_gather:
            await consumer.stop()

            assert consumer._running is False
            mock_gather.assert_called_once()


class TestWithRetry:
    """Tests for with_retry decorator."""

    @pytest.mark.asyncio
    async def test_with_retry_success_first_attempt(self, sample_message):
        """Test handler succeeds on first attempt."""
        call_count = 0

        async def handler(message: Message) -> None:
            nonlocal call_count
            call_count += 1

        wrapped = with_retry(handler, max_attempts=3)
        await wrapped(sample_message)

        assert call_count == 1

    @pytest.mark.asyncio
    async def test_with_retry_success_after_failures(self, sample_message):
        """Test handler succeeds after initial failures."""
        call_count = 0

        async def handler(message: Message) -> None:
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise Exception("Temporary failure")

        wrapped = with_retry(handler, max_attempts=3, backoff_base=0.01)
        await wrapped(sample_message)

        assert call_count == 3

    @pytest.mark.asyncio
    async def test_with_retry_all_attempts_fail(self, sample_message):
        """Test all retry attempts fail."""
        call_count = 0

        async def handler(message: Message) -> None:
            nonlocal call_count
            call_count += 1
            raise Exception("Always fails")

        wrapped = with_retry(handler, max_attempts=3, backoff_base=0.01)

        with pytest.raises(MessageProcessingError, match="failed after 3 attempts"):
            await wrapped(sample_message)

        assert call_count == 3

    @pytest.mark.asyncio
    async def test_with_retry_exponential_backoff(self, sample_message):
        """Test exponential backoff timing."""
        import time

        call_times = []

        async def handler(message: Message) -> None:
            call_times.append(time.time())
            if len(call_times) < 3:
                raise Exception("Fail")

        wrapped = with_retry(handler, max_attempts=3, backoff_base=0.1)
        await wrapped(sample_message)

        # Verify backoff delays (approximately)
        # First retry: 0.1s, second retry: 0.2s
        assert len(call_times) == 3
        if len(call_times) >= 2:
            delay1 = call_times[1] - call_times[0]
            assert delay1 >= 0.1  # At least base delay

        if len(call_times) >= 3:
            delay2 = call_times[2] - call_times[1]
            assert delay2 >= 0.2  # At least 2x base delay


class TestFilterMessages:
    """Tests for filter_messages decorator."""

    @pytest.mark.asyncio
    async def test_filter_messages_passes_matching(self, sample_message):
        """Test that matching messages are processed."""
        handler_called = False

        @filter_messages(lambda msg: msg.queue == "test_queue")
        async def handler(message: Message) -> None:
            nonlocal handler_called
            handler_called = True

        await handler(sample_message)

        assert handler_called

    @pytest.mark.asyncio
    async def test_filter_messages_blocks_non_matching(self, sample_message):
        """Test that non-matching messages are filtered out."""
        handler_called = False

        @filter_messages(lambda msg: msg.queue == "other_queue")
        async def handler(message: Message) -> None:
            nonlocal handler_called
            handler_called = True

        await handler(sample_message)

        assert not handler_called

    @pytest.mark.asyncio
    async def test_filter_messages_by_payload(self):
        """Test filtering by payload content."""
        from datetime import datetime

        high_priority = Message(
            id=str(uuid4()),
            queue="tasks",
            payload={"priority": "high", "data": 1},
            created_at=datetime.now(),
            status=MessageStatus.PENDING,
            attempt=0
        )

        low_priority = Message(
            id=str(uuid4()),
            queue="tasks",
            payload={"priority": "low", "data": 2},
            created_at=datetime.now(),
            status=MessageStatus.PENDING,
            attempt=0
        )

        processed = []

        @filter_messages(lambda msg: msg.payload.get("priority") == "high")
        async def handler(message: Message) -> None:
            processed.append(message.payload["data"])

        await handler(high_priority)
        await handler(low_priority)

        assert processed == [1]

    @pytest.mark.asyncio
    async def test_filter_messages_complex_predicate(self, sample_message):
        """Test filtering with complex predicate."""
        handler_called = False

        @filter_messages(
            lambda msg: (
                msg.status == MessageStatus.PENDING
                and msg.attempt == 0
                and "action" in msg.payload
            )
        )
        async def handler(message: Message) -> None:
            nonlocal handler_called
            handler_called = True

        await handler(sample_message)

        assert handler_called
