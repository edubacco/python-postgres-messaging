"""
Tests for the Broker implementation.
"""

from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from postgres_messaging.broker import (
    PostgresBroker,
    PostgresTransaction,
    create_broker,
    create_broker_from_url,
)
from postgres_messaging.consumer import PostgresConsumer
from postgres_messaging.exceptions import MessagingConnectionError
from postgres_messaging.producer import PostgresProducer
from postgres_messaging.queue import PostgresQueue


class TestPostgresBroker:
    """Tests for PostgresBroker class."""

    def test_broker_initialization(self, broker_config):
        """Test broker initialization."""
        broker = PostgresBroker(broker_config)

        assert broker._config == broker_config
        assert broker._pool is None
        assert broker._connected is False

    @pytest.mark.asyncio
    async def test_connect_success(self, broker_config):
        """Test successful connection to PostgreSQL."""
        broker = PostgresBroker(broker_config)

        with patch("asyncpg.create_pool", new=AsyncMock()) as mock_create_pool:
            mock_pool = AsyncMock()
            mock_conn = AsyncMock()
            mock_conn.fetchval = AsyncMock(return_value=1)
            mock_conn.__aenter__ = AsyncMock(return_value=mock_conn)
            mock_conn.__aexit__ = AsyncMock(return_value=None)
            mock_pool.acquire = Mock(return_value=mock_conn)

            mock_create_pool.return_value = mock_pool

            await broker.connect()

            assert broker._connected is True
            assert broker._pool is not None
            mock_create_pool.assert_called_once()

    @pytest.mark.asyncio
    async def test_connect_already_connected(self, broker_config):
        """Test connecting when already connected."""
        broker = PostgresBroker(broker_config)
        broker._connected = True

        with patch("asyncpg.create_pool", new=AsyncMock()) as mock_create_pool:
            await broker.connect()
            mock_create_pool.assert_not_called()

    @pytest.mark.asyncio
    async def test_connect_failure(self, broker_config):
        """Test connection failure raises error."""
        broker = PostgresBroker(broker_config)

        with patch("asyncpg.create_pool", side_effect=Exception("Connection failed")):
            with pytest.raises(MessagingConnectionError, match="Cannot connect"):
                await broker.connect()

            assert broker._connected is False

    @pytest.mark.asyncio
    async def test_disconnect_success(self, broker_config):
        """Test successful disconnection."""
        broker = PostgresBroker(broker_config)
        broker._connected = True
        mock_pool = AsyncMock()
        broker._pool = mock_pool

        await broker.disconnect()

        assert broker._connected is False
        assert broker._pool is None
        mock_pool.close.assert_called_once()

    @pytest.mark.asyncio
    async def test_disconnect_when_not_connected(self, broker_config):
        """Test disconnecting when not connected."""
        broker = PostgresBroker(broker_config)
        broker._connected = False

        # Should not raise error
        await broker.disconnect()

    @pytest.mark.asyncio
    async def test_disconnect_handles_error(self, broker_config):
        """Test disconnect handles errors gracefully."""
        broker = PostgresBroker(broker_config)
        broker._connected = True
        mock_pool = AsyncMock()
        mock_pool.close = AsyncMock(side_effect=Exception("Close failed"))
        broker._pool = mock_pool

        # Should not raise, just log
        await broker.disconnect()

        assert broker._connected is False
        assert broker._pool is None

    def test_producer_returns_producer(self, broker_config):
        """Test getting producer."""
        broker = PostgresBroker(broker_config)
        broker._connected = True
        broker._pool = AsyncMock()

        producer = broker.producer()

        assert isinstance(producer, PostgresProducer)

    def test_producer_raises_when_not_connected(self, broker_config):
        """Test getting producer when not connected raises error."""
        broker = PostgresBroker(broker_config)
        broker._connected = False

        with pytest.raises(RuntimeError, match="not connected"):
            broker.producer()

    def test_consumer_returns_consumer(self, broker_config):
        """Test getting consumer."""
        broker = PostgresBroker(broker_config)
        broker._connected = True
        broker._pool = AsyncMock()

        consumer = broker.consumer()

        assert isinstance(consumer, PostgresConsumer)

    def test_consumer_uses_config_defaults(self, broker_config):
        """Test consumer uses configuration defaults."""
        broker = PostgresBroker(broker_config)
        broker._connected = True
        broker._pool = AsyncMock()

        consumer = broker.consumer()

        assert isinstance(consumer, PostgresConsumer)
        assert consumer._max_retries == broker_config.queue.max_retries
        assert consumer._visibility_timeout == broker_config.queue.visibility_timeout

    def test_consumer_raises_when_not_connected(self, broker_config):
        """Test getting consumer when not connected raises error."""
        broker = PostgresBroker(broker_config)
        broker._connected = False

        with pytest.raises(RuntimeError, match="not connected"):
            broker.consumer()

    def test_queue_returns_queue(self, broker_config):
        """Test getting queue handle."""
        broker = PostgresBroker(broker_config)
        broker._connected = True
        broker._pool = AsyncMock()

        queue = broker.queue("test_queue")

        assert isinstance(queue, PostgresQueue)
        assert queue.name == "test_queue"

    def test_queue_raises_when_not_connected(self, broker_config):
        """Test getting queue when not connected raises error."""
        broker = PostgresBroker(broker_config)
        broker._connected = False

        with pytest.raises(RuntimeError, match="not connected"):
            broker.queue("test_queue")

    @pytest.mark.asyncio
    async def test_create_queue_success(self, broker_config):
        """Test creating queue."""
        broker = PostgresBroker(broker_config)
        broker._connected = True
        mock_pool = AsyncMock()
        mock_pool.execute = AsyncMock()
        broker._pool = mock_pool

        queue = await broker.create_queue("test_queue")

        assert isinstance(queue, PostgresQueue)
        assert queue.name == "test_queue"
        mock_pool.execute.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_queue_with_custom_settings(self, broker_config):
        """Test creating queue with custom settings."""
        broker = PostgresBroker(broker_config)
        broker._connected = True
        mock_pool = AsyncMock()
        mock_pool.execute = AsyncMock()
        broker._pool = mock_pool

        queue = await broker.create_queue(
            "test_queue", max_retries=5, visibility_timeout=60, dead_letter_queue="dlq"
        )

        assert queue.name == "test_queue"

    def test_transaction_returns_transaction(self, broker_config):
        """Test getting transaction context."""
        broker = PostgresBroker(broker_config)
        broker._connected = True
        broker._pool = AsyncMock()

        transaction = broker.transaction()

        assert isinstance(transaction, PostgresTransaction)

    def test_transaction_raises_when_not_connected(self, broker_config):
        """Test getting transaction when not connected raises error."""
        broker = PostgresBroker(broker_config)
        broker._connected = False

        with pytest.raises(RuntimeError, match="not connected"):
            broker.transaction()

    @pytest.mark.asyncio
    async def test_initialize_schema_success(self, broker_config):
        """Test initializing database schema."""
        broker = PostgresBroker(broker_config)
        broker._connected = True

        mock_conn = AsyncMock()
        mock_conn.execute = AsyncMock()
        mock_conn.fetch = AsyncMock(return_value=[])  # No migrations applied

        # Setup transaction mock
        mock_tx = AsyncMock()
        mock_tx.__aenter__ = AsyncMock(return_value=mock_tx)
        mock_tx.__aexit__ = AsyncMock(return_value=None)
        mock_conn.transaction = Mock(return_value=mock_tx)

        # Setup connection acquisition context manager
        mock_conn.__aenter__ = AsyncMock(return_value=mock_conn)
        mock_conn.__aexit__ = AsyncMock(return_value=None)

        mock_pool = AsyncMock()
        mock_pool.acquire = Mock(return_value=mock_conn)
        broker._pool = mock_pool

        # Mock migration file discovery
        migration_file = MagicMock()
        migration_file.name = "0001_initial.sql"
        migration_file.read_text.return_value = "CREATE TABLE test;"

        with (
            patch("pathlib.Path.exists", return_value=True),
            patch("pathlib.Path.glob", return_value=[migration_file]),
        ):
            await broker.initialize_schema()

        # Should execute the migration SQL and record it
        mock_conn.execute.assert_any_call("CREATE TABLE test;")
        mock_conn.execute.assert_any_call(
            "INSERT INTO postgres_messaging.schema_info (version) VALUES ($1)", 1
        )

    @pytest.mark.asyncio
    async def test_health_check_returns_status(self, broker_config):
        """Test health check returns status."""
        broker = PostgresBroker(broker_config)
        broker._connected = True

        mock_conn = AsyncMock()
        mock_conn.fetchval = AsyncMock(return_value="PostgreSQL 16.0")
        mock_conn.__aenter__ = AsyncMock(return_value=mock_conn)
        mock_conn.__aexit__ = AsyncMock(return_value=None)

        mock_pool = AsyncMock()
        mock_pool.acquire = Mock(return_value=mock_conn)
        mock_pool.get_size = MagicMock(return_value=5)
        mock_pool.get_idle_size = MagicMock(return_value=3)
        broker._pool = mock_pool

        health = await broker.health_check()

        assert health["connected"] is True
        assert health["pool_size"] == 5
        assert health["pool_free"] == 3
        assert health["database_version"] == "PostgreSQL 16.0"

    @pytest.mark.asyncio
    async def test_context_manager_connects_and_disconnects(self, broker_config):
        """Test broker as context manager."""
        broker = PostgresBroker(broker_config)

        with (
            patch.object(broker, "connect", new=AsyncMock()) as mock_connect,
            patch.object(broker, "disconnect", new=AsyncMock()) as mock_disconnect,
        ):
            async with broker:
                pass

            mock_connect.assert_called_once()
            mock_disconnect.assert_called_once()


class TestPostgresTransaction:
    """Tests for PostgresTransaction class."""

    @pytest.mark.asyncio
    async def test_transaction_context_manager(self, broker_config):
        """Test transaction context manager."""
        mock_pool = AsyncMock()
        mock_conn = AsyncMock()
        mock_transaction = AsyncMock()

        mock_conn.transaction = MagicMock(return_value=mock_transaction)
        mock_transaction.start = AsyncMock()
        mock_transaction.commit = AsyncMock()
        mock_transaction.rollback = AsyncMock()

        mock_pool.acquire = AsyncMock(return_value=mock_conn)
        mock_pool.release = AsyncMock()

        tx = PostgresTransaction(mock_pool, broker_config)

        async with tx:
            pass

        mock_pool.acquire.assert_called_once()
        mock_transaction.start.assert_called_once()
        mock_transaction.commit.assert_called_once()
        mock_pool.release.assert_called_once()

    @pytest.mark.asyncio
    async def test_transaction_rollback_on_error(self, broker_config):
        """Test transaction rolls back on error."""
        mock_pool = AsyncMock()
        mock_conn = AsyncMock()
        mock_transaction = AsyncMock()

        mock_conn.transaction = MagicMock(return_value=mock_transaction)
        mock_transaction.start = AsyncMock()
        mock_transaction.commit = AsyncMock()
        mock_transaction.rollback = AsyncMock()

        mock_pool.acquire = AsyncMock(return_value=mock_conn)
        mock_pool.release = AsyncMock()

        tx = PostgresTransaction(mock_pool, broker_config)

        try:
            async with tx:
                raise Exception("Test error")
        except Exception:
            pass

        mock_transaction.rollback.assert_called_once()
        mock_transaction.commit.assert_not_called()

    @pytest.mark.asyncio
    async def test_transaction_producer(self, broker_config):
        """Test getting producer within transaction."""
        mock_pool = AsyncMock()
        mock_conn = AsyncMock()
        mock_transaction = AsyncMock()

        mock_conn.transaction = MagicMock(return_value=mock_transaction)
        mock_transaction.start = AsyncMock()
        mock_transaction.commit = AsyncMock()
        mock_transaction.__aenter__ = AsyncMock(return_value=mock_transaction)
        mock_transaction.__aexit__ = AsyncMock()

        mock_pool.acquire = AsyncMock(return_value=mock_conn)
        mock_pool.release = AsyncMock()

        tx = PostgresTransaction(mock_pool, broker_config)
        tx._connection = mock_conn  # Set manually for test

        producer = tx.producer()

        assert isinstance(producer, PostgresProducer)

    def test_transaction_producer_raises_when_not_started(self, broker_config):
        """Test getting producer before transaction start raises error."""
        mock_pool = AsyncMock()
        tx = PostgresTransaction(mock_pool, broker_config)

        with pytest.raises(RuntimeError, match="Transaction not started"):
            tx.producer()


class TestCreateBroker:
    """Tests for create_broker factory function."""

    def test_create_broker_returns_broker(self, broker_config):
        """Test factory function returns broker."""
        broker = create_broker(broker_config)

        assert isinstance(broker, PostgresBroker)
        assert broker._config == broker_config

    def test_create_broker_not_connected(self, broker_config):
        """Test created broker is not connected."""
        broker = create_broker(broker_config)

        assert broker._connected is False


class TestCreateBrokerFromUrl:
    """Tests for create_broker_from_url function."""

    @pytest.mark.asyncio
    async def test_create_broker_from_url_success(self):
        """Test creating broker from PostgreSQL URL."""
        url = "postgresql://user:pass@localhost:5432/testdb"

        with patch("postgres_messaging.broker.PostgresBroker") as MockBroker:
            mock_broker = AsyncMock()
            mock_broker.connect = AsyncMock()
            MockBroker.return_value = mock_broker

            await create_broker_from_url(url)

            MockBroker.assert_called_once()
            mock_broker.connect.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_broker_from_url_with_options(self):
        """Test creating broker with custom options."""
        url = "postgresql://user:pass@localhost:5432/testdb"

        with patch("postgres_messaging.broker.PostgresBroker") as MockBroker:
            mock_broker = AsyncMock()
            mock_broker.connect = AsyncMock()
            MockBroker.return_value = mock_broker

            await create_broker_from_url(url, pool_size=20, max_retries=5)

            MockBroker.assert_called_once()
            call_args = MockBroker.call_args[0][0]
            assert call_args.database.pool_size == 20
            assert call_args.queue.max_retries == 5

    @pytest.mark.asyncio
    async def test_create_broker_from_url_invalid_scheme(self):
        """Test invalid URL scheme raises error."""
        url = "http://localhost/test"

        with pytest.raises(ValueError, match="Invalid URL scheme"):
            await create_broker_from_url(url)

    @pytest.mark.asyncio
    async def test_create_broker_from_url_parses_components(self):
        """Test URL components are parsed correctly."""
        url = "postgresql://myuser:mypass@dbhost:5433/mydb"

        with patch("postgres_messaging.broker.PostgresBroker") as MockBroker:
            mock_broker = AsyncMock()
            mock_broker.connect = AsyncMock()
            MockBroker.return_value = mock_broker

            await create_broker_from_url(url)

            call_args = MockBroker.call_args[0][0]
            assert call_args.database.host == "dbhost"
            assert call_args.database.port == 5433
            assert call_args.database.database == "mydb"
            assert call_args.database.user == "myuser"
            assert call_args.database.password == "mypass"
