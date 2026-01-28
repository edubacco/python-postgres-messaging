"""
Tests for the Queue implementation.
"""

import pytest
from unittest.mock import AsyncMock, Mock

from postgres_messaging.queue import PostgresQueue, create_queue_if_not_exists, list_queues
from postgres_messaging.exceptions import QueueNotFoundError


class TestPostgresQueue:
    """Tests for PostgresQueue class."""

    def test_queue_initialization(self, mock_pool):
        """Test queue initialization."""
        queue = PostgresQueue(mock_pool, "test_queue")

        assert queue.name == "test_queue"
        assert queue._pool == mock_pool

    def test_queue_name_property(self, mock_pool):
        """Test queue name property."""
        queue = PostgresQueue(mock_pool, "my_queue")

        assert queue.name == "my_queue"

    @pytest.mark.asyncio
    async def test_size_returns_count(self, mock_pool):
        """Test getting queue size."""
        mock_pool.fetchval = AsyncMock(return_value=42)

        queue = PostgresQueue(mock_pool, "test_queue")
        size = await queue.size()

        assert size == 42
        mock_pool.fetchval.assert_called_once()

    @pytest.mark.asyncio
    async def test_size_returns_zero_when_empty(self, mock_pool):
        """Test getting size of empty queue."""
        mock_pool.fetchval = AsyncMock(return_value=0)

        queue = PostgresQueue(mock_pool, "test_queue")
        size = await queue.size()

        assert size == 0

    @pytest.mark.asyncio
    async def test_size_handles_none_result(self, mock_pool):
        """Test handling None result from database."""
        mock_pool.fetchval = AsyncMock(return_value=None)

        queue = PostgresQueue(mock_pool, "test_queue")
        size = await queue.size()

        assert size == 0

    @pytest.mark.asyncio
    async def test_purge_removes_messages(self, mock_pool):
        """Test purging queue removes all messages."""
        mock_pool.fetchval = AsyncMock(return_value=10)

        queue = PostgresQueue(mock_pool, "test_queue")
        removed = await queue.purge()

        assert removed == 10
        mock_pool.fetchval.assert_called_once()
        call_args = mock_pool.fetchval.call_args[0]
        assert "purge_queue" in call_args[0]

    @pytest.mark.asyncio
    async def test_purge_empty_queue(self, mock_pool):
        """Test purging empty queue."""
        mock_pool.fetchval = AsyncMock(return_value=0)

        queue = PostgresQueue(mock_pool, "test_queue")
        removed = await queue.purge()

        assert removed == 0

    @pytest.mark.asyncio
    async def test_purge_nonexistent_queue_raises_error(self, mock_pool):
        """Test purging non-existent queue raises error."""
        mock_pool.fetchval = AsyncMock(side_effect=Exception("Queue not found"))

        queue = PostgresQueue(mock_pool, "nonexistent")

        with pytest.raises(QueueNotFoundError, match="Error purging queue"):
            await queue.purge()

    @pytest.mark.asyncio
    async def test_stats_returns_all_counts(self, mock_pool):
        """Test getting queue statistics."""
        mock_row = {
            'pending_count': 5,
            'processing_count': 2,
            'failed_count': 1,
            'completed_count': 100,
            'dead_letter_count': 3
        }
        mock_pool.fetchrow = AsyncMock(return_value=mock_row)

        queue = PostgresQueue(mock_pool, "test_queue")
        stats = await queue.stats()

        assert stats['pending'] == 5
        assert stats['processing'] == 2
        assert stats['failed'] == 1
        assert stats['completed'] == 100
        assert stats['dead_letter'] == 3

    @pytest.mark.asyncio
    async def test_stats_handles_none_values(self, mock_pool):
        """Test stats handles None values from database."""
        mock_row = {
            'pending_count': None,
            'processing_count': 5,
            'failed_count': None,
            'completed_count': None,
            'dead_letter_count': 0
        }
        mock_pool.fetchrow = AsyncMock(return_value=mock_row)

        queue = PostgresQueue(mock_pool, "test_queue")
        stats = await queue.stats()

        assert stats['pending'] == 0
        assert stats['processing'] == 5
        assert stats['failed'] == 0
        assert stats['completed'] == 0
        assert stats['dead_letter'] == 0

    @pytest.mark.asyncio
    async def test_stats_handles_no_row(self, mock_pool):
        """Test stats when queue doesn't exist."""
        mock_pool.fetchrow = AsyncMock(return_value=None)

        queue = PostgresQueue(mock_pool, "test_queue")
        stats = await queue.stats()

        assert stats == {
            'pending': 0,
            'processing': 0,
            'failed': 0,
            'completed': 0,
            'dead_letter': 0
        }

    @pytest.mark.asyncio
    async def test_exists_returns_true(self, mock_pool):
        """Test checking if queue exists."""
        mock_pool.fetchval = AsyncMock(return_value=True)

        queue = PostgresQueue(mock_pool, "test_queue")
        exists = await queue.exists()

        assert exists is True

    @pytest.mark.asyncio
    async def test_exists_returns_false(self, mock_pool):
        """Test checking if queue doesn't exist."""
        mock_pool.fetchval = AsyncMock(return_value=False)

        queue = PostgresQueue(mock_pool, "nonexistent")
        exists = await queue.exists()

        assert exists is False

    @pytest.mark.asyncio
    async def test_delete_queue_success(self, mock_pool):
        """Test deleting queue."""
        mock_conn = AsyncMock()
        mock_transaction = AsyncMock()

        mock_conn.transaction = Mock(return_value=mock_transaction)
        mock_conn.execute = AsyncMock(return_value="DELETE 1")
        mock_conn.__aenter__ = AsyncMock(return_value=mock_conn)
        mock_conn.__aexit__ = AsyncMock(return_value=None)
        mock_transaction.__aenter__ = AsyncMock(return_value=mock_transaction)
        mock_transaction.__aexit__ = AsyncMock(return_value=None)

        mock_pool.acquire = Mock(return_value=mock_conn)

        queue = PostgresQueue(mock_pool, "test_queue")
        deleted = await queue.delete()

        assert deleted is True

    @pytest.mark.asyncio
    async def test_delete_nonexistent_queue(self, mock_pool):
        """Test deleting non-existent queue."""
        mock_conn = AsyncMock()
        mock_transaction = AsyncMock()

        mock_conn.transaction = Mock(return_value=mock_transaction)
        mock_conn.execute = AsyncMock(return_value="DELETE 0")
        mock_conn.__aenter__ = AsyncMock(return_value=mock_conn)
        mock_conn.__aexit__ = AsyncMock(return_value=None)
        mock_transaction.__aenter__ = AsyncMock(return_value=mock_transaction)
        mock_transaction.__aexit__ = AsyncMock(return_value=None)

        mock_pool.acquire = Mock(return_value=mock_conn)

        queue = PostgresQueue(mock_pool, "nonexistent")
        deleted = await queue.delete()

        assert deleted is False


class TestCreateQueueIfNotExists:
    """Tests for create_queue_if_not_exists function."""

    @pytest.mark.asyncio
    async def test_create_queue_with_defaults(self, mock_pool):
        """Test creating queue with default settings."""
        mock_pool.execute = AsyncMock()

        queue = await create_queue_if_not_exists(mock_pool, "test_queue")

        assert isinstance(queue, PostgresQueue)
        assert queue.name == "test_queue"
        mock_pool.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_queue_with_custom_settings(self, mock_pool):
        """Test creating queue with custom settings."""
        mock_pool.execute = AsyncMock()

        queue = await create_queue_if_not_exists(
            mock_pool,
            "test_queue",
            max_retries=5,
            visibility_timeout=60,
            dead_letter_queue="dlq"
        )

        assert queue.name == "test_queue"

        call_args = mock_pool.execute.call_args[0]
        assert call_args[1] == "test_queue"
        assert call_args[2] == 5  # max_retries
        assert call_args[3] == 60  # visibility_timeout
        assert call_args[4] == "dlq"  # dead_letter_queue

    @pytest.mark.asyncio
    async def test_create_queue_idempotent(self, mock_pool):
        """Test creating queue multiple times is idempotent."""
        mock_pool.execute = AsyncMock()

        queue1 = await create_queue_if_not_exists(mock_pool, "test_queue")
        queue2 = await create_queue_if_not_exists(mock_pool, "test_queue")

        assert queue1.name == queue2.name
        assert mock_pool.execute.call_count == 2


class TestListQueues:
    """Tests for list_queues function."""

    @pytest.mark.asyncio
    async def test_list_queues_returns_names(self, mock_pool):
        """Test listing all queues."""
        mock_pool.fetch = AsyncMock(return_value=[
            {'name': 'queue1'},
            {'name': 'queue2'},
            {'name': 'queue3'}
        ])

        queues = await list_queues(mock_pool)

        assert queues == ['queue1', 'queue2', 'queue3']

    @pytest.mark.asyncio
    async def test_list_queues_empty(self, mock_pool):
        """Test listing queues when none exist."""
        mock_pool.fetch = AsyncMock(return_value=[])

        queues = await list_queues(mock_pool)

        assert queues == []

    @pytest.mark.asyncio
    async def test_list_queues_ordered_by_creation(self, mock_pool):
        """Test queues are ordered by creation time."""
        mock_pool.fetch = AsyncMock(return_value=[
            {'name': 'newest'},
            {'name': 'middle'},
            {'name': 'oldest'}
        ])

        queues = await list_queues(mock_pool)

        # Should be in order returned by query (DESC by created_at)
        assert queues == ['newest', 'middle', 'oldest']
