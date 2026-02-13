"""Integration tests for Dead Letter Queue functionality."""

import asyncio
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from postgres_messaging import PostgresBroker


class TestDLQIntegration:
    """Test Dead Letter Queue behavior."""

    @pytest.mark.asyncio
    async def test_message_moves_to_dlq_after_max_retries(self, broker: PostgresBroker) -> None:
        """Test that a message is marked as dead_letter after exceeding max_retries."""
        queue_name = "dlq_test_queue"
        # Set max_retries to 1 so it fails and goes to DLQ on the first failure
        queue = await broker.create_queue(queue_name, max_retries=1)
        producer = broker.producer()
        consumer = broker.consumer()

        # Send message
        await producer.send(queue=queue_name, payload={"test": "dlq"})

        # Handler that always fails
        attempts = 0

        async def failing_handler(msg):
            nonlocal attempts
            attempts += 1
            raise ValueError("Intentional failure")

        # Process message
        task = asyncio.create_task(consumer.consume(queue=queue_name, handler=failing_handler))

        # Wait a bit for processing to happen
        for _ in range(20):
            if attempts >= 1:
                break
            await asyncio.sleep(0.1)

        await consumer.stop()
        await task

        assert attempts == 1

        # Check stats
        stats = await queue.stats()
        assert stats["dead_letter"] == 1
        assert stats["pending"] == 0
        assert stats["failed"] == 0

        # Directly check message status in DB
        async with broker._ensure_connected().acquire() as conn:
            row = await conn.fetchrow(
                "SELECT status, attempt, error FROM messages WHERE queue = $1", queue_name
            )
            assert row["status"] == "dead_letter"
            assert row["attempt"] == 1
            assert "Intentional failure" in row["error"]

        # Cleanup
        await queue.delete()

    @pytest.mark.asyncio
    async def test_message_not_in_dlq_before_max_retries(self, broker: PostgresBroker) -> None:
        """Test that a message is marked as failed (not dead_letter) before max_retries."""
        queue_name = "retry_test_queue"
        # Set max_retries to 2 so it retries once before going to DLQ
        queue = await broker.create_queue(queue_name, max_retries=2)
        producer = broker.producer()
        consumer = broker.consumer()

        # Send message
        await producer.send(queue=queue_name, payload={"test": "retry"})

        # Handler that fails
        attempts = 0

        async def failing_handler(msg):
            nonlocal attempts
            attempts += 1
            raise ValueError("Retry failure")

        # Process message (first attempt)
        task = asyncio.create_task(consumer.consume(queue=queue_name, handler=failing_handler))

        # Wait for first attempt
        for _ in range(20):
            if attempts >= 1:
                break
            await asyncio.sleep(0.1)

        await consumer.stop()
        await task

        assert attempts == 1

        # Check stats - should be in 'failed' state, not 'dead_letter'
        stats = await queue.stats()
        assert stats["failed"] == 1
        assert stats["dead_letter"] == 0

        # Directly check message status in DB
        async with broker._ensure_connected().acquire() as conn:
            row = await conn.fetchrow(
                "SELECT status, attempt FROM messages WHERE queue = $1", queue_name
            )
            assert row["status"] == "failed"
            assert row["attempt"] == 1

        # Cleanup
        await queue.delete()
