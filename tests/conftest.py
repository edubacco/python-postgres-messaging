"""
Pytest configuration and fixtures for tests.
"""

import asyncio
from datetime import datetime
from typing import AsyncGenerator
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
import asyncpg

from postgres_messaging.config import DatabaseConfig, QueueConfig, BrokerConfig
from postgres_messaging.interfaces import Message, MessageStatus


@pytest.fixture
def database_config() -> DatabaseConfig:
    """Create test database configuration."""
    return DatabaseConfig(
        host="localhost",
        port=5432,
        database="messaging_test",
        user="postgres",
        password="secret",
        pool_size=5,
        pool_timeout=10
    )


@pytest.fixture
def queue_config() -> QueueConfig:
    """Create test queue configuration."""
    return QueueConfig(
        max_retries=3,
        visibility_timeout=30,
        retry_backoff="exponential"
    )


@pytest.fixture
def broker_config(database_config: DatabaseConfig, queue_config: QueueConfig) -> BrokerConfig:
    """Create test broker configuration."""
    return BrokerConfig(
        database=database_config,
        queue=queue_config
    )


@pytest.fixture
def mock_pool() -> AsyncMock:
    """Create mock connection pool."""
    pool = AsyncMock(spec=asyncpg.Pool)
    pool.acquire = AsyncMock()
    pool.release = AsyncMock()
    pool.close = AsyncMock()
    pool.fetchval = AsyncMock()
    pool.fetchrow = AsyncMock()
    pool.fetch = AsyncMock()
    pool.execute = AsyncMock()
    pool.get_size = MagicMock(return_value=5)
    pool.get_idle_size = MagicMock(return_value=3)
    return pool


@pytest.fixture
def mock_connection() -> AsyncMock:
    """Create mock database connection."""
    conn = AsyncMock(spec=asyncpg.Connection)
    conn.fetchval = AsyncMock()
    conn.fetchrow = AsyncMock()
    conn.fetch = AsyncMock()
    conn.execute = AsyncMock()
    conn.transaction = MagicMock()
    conn.add_listener = AsyncMock()
    return conn


@pytest.fixture
def sample_message() -> Message:
    """Create sample message for testing."""
    return Message(
        id=str(uuid4()),
        queue="test_queue",
        payload={"action": "test", "data": 42},
        created_at=datetime.now(),
        status=MessageStatus.PENDING,
        attempt=0,
        error=None
    )


@pytest.fixture
def sample_message_dict() -> dict:
    """Create sample message as dict (database row format)."""
    return {
        'id': uuid4(),
        'queue': 'test_queue',
        'payload': {"action": "test", "data": 42},
        'status': 'pending',
        'attempt': 0,
        'created_at': datetime.now(),
        'available_at': datetime.now(),
        'error': None
    }


@pytest.fixture
async def mock_pool_context() -> AsyncGenerator[AsyncMock, None]:
    """Create mock pool with context manager support."""
    pool = AsyncMock(spec=asyncpg.Pool)
    conn = AsyncMock(spec=asyncpg.Connection)

    # Setup connection acquisition
    pool.acquire = AsyncMock(return_value=conn)
    pool.release = AsyncMock()
    pool.close = AsyncMock()

    # Setup connection methods
    conn.fetchval = AsyncMock()
    conn.fetchrow = AsyncMock()
    conn.fetch = AsyncMock()
    conn.execute = AsyncMock()
    conn.transaction = MagicMock()

    yield pool

    # Cleanup
    await pool.close()


@pytest.fixture
def event_loop():
    """Create event loop for async tests."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()
