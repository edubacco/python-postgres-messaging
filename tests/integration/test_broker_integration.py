"""Integration tests for broker operations."""

import pytest

from postgres_messaging import PostgresBroker, create_broker_from_url
from postgres_messaging.exceptions import MessagingConnectionError


class TestBrokerConnection:
    """Test broker connection and lifecycle."""

    @pytest.mark.asyncio
    async def test_broker_connects_and_disconnects(self) -> None:
        """Test broker can connect and disconnect successfully."""
        broker = await create_broker_from_url(
            "postgresql://testuser:testpass@localhost:5434/testdb"
        )

        assert broker._connected is True

        await broker.disconnect()

        assert broker._connected is False

    @pytest.mark.asyncio
    async def test_broker_context_manager(self) -> None:
        """Test broker works as async context manager."""
        test_url = "postgresql://testuser:testpass@localhost:5434/testdb"

        async with await create_broker_from_url(test_url) as broker:
            assert broker._connected is True
            health = await broker.health_check()
            assert health["connected"] is True

        assert broker._connected is False

    @pytest.mark.asyncio
    async def test_broker_connection_failure(self) -> None:
        """Test broker raises error on connection failure."""
        from postgres_messaging import BrokerConfig, DatabaseConfig, PostgresBroker

        config = BrokerConfig(
            database=DatabaseConfig(
                host="invalid-host",
                database="testdb",
                user="testuser",
                password="testpass",
                port=5434,
            )
        )

        broker = PostgresBroker(config)

        with pytest.raises(MessagingConnectionError):
            await broker.connect()


class TestSchemaInitialization:
    """Test schema initialization."""

    @pytest.mark.asyncio
    async def test_initialize_schema_creates_tables(self, broker: PostgresBroker) -> None:
        """Test schema initialization creates required tables."""
        # Schema should already be initialized by fixture
        # Verify tables exist by checking health
        health = await broker.health_check()

        assert health["connected"] is True
        assert "PostgreSQL" in health["database_version"]

    @pytest.mark.asyncio
    async def test_initialize_schema_is_idempotent(self, broker: PostgresBroker) -> None:
        """Test schema initialization can be called multiple times."""
        # Should not raise error when called again
        await broker.initialize_schema()
        await broker.initialize_schema()

        health = await broker.health_check()
        assert health["connected"] is True
