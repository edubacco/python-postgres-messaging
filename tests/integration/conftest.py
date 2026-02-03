"""Integration test fixtures."""

from collections.abc import AsyncGenerator

import pytest

from postgres_messaging import PostgresBroker, create_broker_from_url


@pytest.fixture
async def broker() -> AsyncGenerator[PostgresBroker, None]:
    """Create a connected broker for integration tests."""
    test_url = "postgresql://testuser:testpass@localhost:5434/testdb"

    broker = await create_broker_from_url(test_url, pool_size=5)

    # Initialize schema
    await broker.initialize_schema()

    yield broker

    # Cleanup
    await broker.disconnect()


@pytest.fixture
async def clean_queue(broker: PostgresBroker) -> AsyncGenerator[str, None]:
    """Create a clean test queue and clean it up after the test."""
    queue_name = "test_queue"

    # Create queue
    await broker.create_queue(queue_name)

    yield queue_name

    # Cleanup: delete queue
    queue = broker.queue(queue_name)
    await queue.delete()
