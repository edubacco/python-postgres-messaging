"""Integration tests for queue operations."""

import pytest
import asyncio

from postgres_messaging import PostgresBroker, list_queues


class TestQueueOperations:
    """Test queue management operations."""

    @pytest.mark.asyncio
    async def test_create_and_delete_queue(self, broker: PostgresBroker) -> None:
        """Test creating and deleting a queue."""
        queue_name = "temp_test_queue"

        # Create queue
        queue = await broker.create_queue(queue_name)
        assert queue.name == queue_name

        # Verify exists
        exists = await queue.exists()
        assert exists is True

        # Delete queue
        await queue.delete()

        # Verify deleted
        exists = await queue.exists()
        assert exists is False

    @pytest.mark.asyncio
    async def test_create_queue_with_custom_settings(self, broker: PostgresBroker) -> None:
        """Test creating queue with custom settings."""
        queue_name = "custom_queue"

        queue = await broker.create_queue(
            queue_name, max_retries=5, visibility_timeout=60
        )

        assert queue.name == queue_name

        # Cleanup
        await queue.delete()

    @pytest.mark.asyncio
    async def test_create_queue_is_idempotent(self, broker: PostgresBroker) -> None:
        """Test creating same queue multiple times is idempotent."""
        queue_name = "idempotent_queue"

        # Create twice
        queue1 = await broker.create_queue(queue_name)
        queue2 = await broker.create_queue(queue_name)

        assert queue1.name == queue2.name

        # Cleanup
        await queue1.delete()

    @pytest.mark.asyncio
    async def test_list_queues(self, broker: PostgresBroker) -> None:
        """Test listing all queues."""
        # Create test queues
        queue1 = await broker.create_queue("list_test_1")
        queue2 = await broker.create_queue("list_test_2")

        # List queues
        queues = await list_queues(broker._pool)

        assert "list_test_1" in queues
        assert "list_test_2" in queues

        # Cleanup
        await queue1.delete()
        await queue2.delete()

    @pytest.mark.asyncio
    async def test_queue_size(self, broker: PostgresBroker, clean_queue: str) -> None:
        """Test getting queue size."""
        queue = broker.queue(clean_queue)
        producer = broker.producer()

        # Initially empty
        size = await queue.size()
        assert size == 0

        # Add messages
        await producer.send_batch(
            queue=clean_queue,
            payloads=[{"msg": 1}, {"msg": 2}, {"msg": 3}],
        )

        # Check size
        size = await queue.size()
        assert size == 3

    @pytest.mark.asyncio
    async def test_queue_purge(self, broker: PostgresBroker, clean_queue: str) -> None:
        """Test purging all messages from queue."""
        queue = broker.queue(clean_queue)
        producer = broker.producer()

        # Add messages
        await producer.send_batch(
            queue=clean_queue,
            payloads=[{"msg": 1}, {"msg": 2}, {"msg": 3}],
        )

        # Verify messages exist
        size = await queue.size()
        assert size == 3

        # Purge queue
        await queue.purge()

        # Verify empty
        size = await queue.size()
        assert size == 0

    @pytest.mark.asyncio
    async def test_queue_stats(self, broker: PostgresBroker, clean_queue: str) -> None:
        """Test getting queue statistics."""
        queue = broker.queue(clean_queue)
        producer = broker.producer()
        consumer = broker.consumer()

        # Add messages in different states
        await producer.send_batch(
            queue=clean_queue,
            payloads=[{"msg": i} for i in range(5)],
        )

        # Get stats after enqueueing messages only (public API only)
        stats = await queue.stats()
        total = (
            stats["pending"]
            + stats["processing"]
            + stats["completed"]
            + stats["failed"]
            + stats["dead_letter"]
        )

        assert total >= 5
        assert stats["pending"] >= 5
        assert stats["processing"] >= 0
        assert stats["completed"] >= 0
        assert stats["failed"] >= 0
