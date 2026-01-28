"""
Broker implementation for managing messaging infrastructure.
"""

import logging
from typing import Any

import asyncpg

from .interfaces import Producer, Consumer, Queue, Transaction
from .config import BrokerConfig
from .producer import PostgresProducer
from .consumer import PostgresConsumer
from .queue import PostgresQueue, create_queue_if_not_exists
from .exceptions import ConnectionError as MessagingConnectionError


logger = logging.getLogger(__name__)


class PostgresBroker:
    """
    PostgreSQL-based message broker.

    Manages connection pooling, queue lifecycle, and provides
    factory methods for producers and consumers.
    """

    def __init__(self, config: BrokerConfig):
        """
        Initialize broker with configuration.

        Args:
            config: Broker configuration including database settings
        """
        self._config = config
        self._pool: asyncpg.Pool | None = None
        self._connected = False

    async def connect(self) -> None:
        """
        Establish connection to PostgreSQL.

        Creates connection pool and initializes database schema.

        Raises:
            MessagingConnectionError: If connection fails
        """
        if self._connected:
            logger.warning("Broker already connected")
            return

        db_config = self._config.database

        try:
            logger.info(
                f"Connecting to PostgreSQL at {db_config.host}:{db_config.port}"
            )

            self._pool = await asyncpg.create_pool(
                host=db_config.host,
                port=db_config.port,
                database=db_config.database,
                user=db_config.user,
                password=db_config.password,
                min_size=max(1, db_config.pool_size // 2),
                max_size=db_config.pool_size,
                timeout=db_config.pool_timeout,
                command_timeout=60,
            )

            # Test connection
            async with self._pool.acquire() as conn:
                await conn.fetchval("SELECT 1")

            self._connected = True
            logger.info("Successfully connected to PostgreSQL")

        except Exception as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            raise MessagingConnectionError(
                f"Cannot connect to PostgreSQL: {e}"
            ) from e

    async def disconnect(self) -> None:
        """
        Close connection and cleanup resources.

        Closes the connection pool and releases all resources.
        """
        if not self._connected:
            return

        logger.info("Disconnecting from PostgreSQL")

        if self._pool:
            try:
                await self._pool.close()
            except Exception as e:
                logger.error(f"Error closing connection pool: {e}")
            finally:
                self._pool = None

        self._connected = False
        logger.info("Disconnected from PostgreSQL")

    def producer(self) -> Producer:
        """
        Create a message producer.

        Returns:
            Producer instance for sending messages

        Raises:
            RuntimeError: If broker is not connected
        """
        self._ensure_connected()
        return PostgresProducer(self._pool)

    def consumer(self) -> Consumer:
        """
        Create a message consumer.

        Returns:
            Consumer instance for processing messages

        Raises:
            RuntimeError: If broker is not connected
        """
        self._ensure_connected()

        queue_config = self._config.queue

        return PostgresConsumer(
            self._pool,
            max_retries=queue_config.max_retries,
            visibility_timeout=queue_config.visibility_timeout
        )

    def queue(self, name: str) -> Queue:
        """
        Get queue handle by name.

        Args:
            name: Queue name

        Returns:
            Queue instance for operations

        Raises:
            RuntimeError: If broker is not connected
        """
        self._ensure_connected()
        return PostgresQueue(self._pool, name)

    async def create_queue(
        self,
        name: str,
        *,
        max_retries: int | None = None,
        visibility_timeout: int | None = None,
        dead_letter_queue: str | None = None
    ) -> Queue:
        """
        Create a new queue if it doesn't exist.

        Args:
            name: Queue name
            max_retries: Override default max retries
            visibility_timeout: Override default visibility timeout
            dead_letter_queue: Optional dead letter queue name

        Returns:
            Created or existing queue

        Raises:
            RuntimeError: If broker is not connected
        """
        self._ensure_connected()

        queue_config = self._config.queue

        return await create_queue_if_not_exists(
            self._pool,
            name,
            max_retries=max_retries or queue_config.max_retries,
            visibility_timeout=visibility_timeout or queue_config.visibility_timeout,
            dead_letter_queue=dead_letter_queue or queue_config.dead_letter_queue
        )

    def transaction(self) -> Transaction:
        """
        Create a transaction context for atomic operations.

        Returns:
            Transaction context manager

        Raises:
            RuntimeError: If broker is not connected

        Example:
            async with broker.transaction() as tx:
                producer = tx.producer()
                await producer.send(queue="orders", payload={...})
                await producer.send(queue="emails", payload={...})
                # Both sends are atomic
        """
        self._ensure_connected()
        return PostgresTransaction(self._pool, self._config)

    async def initialize_schema(self) -> None:
        """
        Initialize database schema.

        Creates tables, indexes, functions, and triggers if they don't exist.
        This is idempotent and safe to call multiple times.

        Raises:
            RuntimeError: If broker is not connected
        """
        self._ensure_connected()

        logger.info("Initializing database schema")

        async with self._pool.acquire() as conn:
            # Read schema file
            import os
            schema_path = os.path.join(
                os.path.dirname(__file__),
                'schema.sql'
            )

            with open(schema_path, 'r') as f:
                schema_sql = f.read()

            # Execute schema
            await conn.execute(schema_sql)

        logger.info("Database schema initialized successfully")

    async def health_check(self) -> dict[str, Any]:
        """
        Check broker health and return status information.

        Returns:
            Dictionary with health status:
            - connected: bool
            - pool_size: int
            - pool_free: int
            - database_version: str

        Raises:
            RuntimeError: If broker is not connected
        """
        self._ensure_connected()

        async with self._pool.acquire() as conn:
            version = await conn.fetchval("SELECT version()")
            pool_size = self._pool.get_size()
            pool_free = self._pool.get_idle_size()

        return {
            "connected": self._connected,
            "pool_size": pool_size,
            "pool_free": pool_free,
            "pool_max": self._config.database.pool_size,
            "database_version": version,
        }

    def _ensure_connected(self) -> None:
        """
        Ensure broker is connected.

        Raises:
            RuntimeError: If broker is not connected
        """
        if not self._connected or self._pool is None:
            raise RuntimeError(
                "Broker is not connected. Call connect() first."
            )

    async def __aenter__(self) -> 'PostgresBroker':
        """Context manager entry: connect to database."""
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit: disconnect from database."""
        await self.disconnect()


class PostgresTransaction:
    """
    Transaction context for atomic message operations.

    Allows sending multiple messages atomically with ACID guarantees.
    """

    def __init__(self, pool: asyncpg.Pool, config: BrokerConfig):
        """
        Initialize transaction.

        Args:
            pool: Connection pool
            config: Broker configuration
        """
        self._pool = pool
        self._config = config
        self._connection: asyncpg.Connection | None = None
        self._transaction: asyncpg.transaction.Transaction | None = None

    async def __aenter__(self) -> 'PostgresTransaction':
        """
        Start transaction.

        Acquires a connection and begins a database transaction.

        Returns:
            Self for use in context
        """
        self._connection = await self._pool.acquire()
        self._transaction = self._connection.transaction()
        await self._transaction.start()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """
        Commit or rollback transaction.

        If an exception occurred, rollback. Otherwise, commit.

        Args:
            exc_type: Exception type if raised
            exc_val: Exception value if raised
            exc_tb: Exception traceback if raised
        """
        try:
            if exc_type is not None:
                # Exception occurred, rollback
                logger.warning(f"Transaction failed, rolling back: {exc_val}")
                if self._transaction:
                    await self._transaction.rollback()
            else:
                # Success, commit
                if self._transaction:
                    await self._transaction.commit()
                logger.debug("Transaction committed")
        finally:
            # Always release connection back to pool
            if self._connection:
                await self._pool.release(self._connection)
                self._connection = None
            self._transaction = None

    def producer(self) -> Producer:
        """
        Get producer within transaction context.

        Returns:
            Producer that uses the transaction's connection

        Raises:
            RuntimeError: If called outside transaction context
        """
        if self._connection is None:
            raise RuntimeError(
                "Transaction not started. Use within async with block."
            )

        return PostgresProducer(self._pool, connection=self._connection)


# Factory function for convenient broker creation
def create_broker(config: BrokerConfig) -> PostgresBroker:
    """
    Create a PostgreSQL message broker.

    This is a convenience factory function.

    Args:
        config: Broker configuration

    Returns:
        Configured broker instance (not yet connected)

    Example:
        config = BrokerConfig(
            database=DatabaseConfig(
                host="localhost",
                database="messaging",
                user="postgres",
                password="secret"
            )
        )
        broker = create_broker(config)
        await broker.connect()
    """
    return PostgresBroker(config)


# Functional helper for creating broker from URL
async def create_broker_from_url(
    url: str,
    *,
    pool_size: int = 10,
    pool_timeout: int = 30,
    max_retries: int = 3,
    visibility_timeout: int = 30
) -> PostgresBroker:
    """
    Create and connect broker from PostgreSQL URL.

    Args:
        url: PostgreSQL connection URL (postgresql://user:pass@host:port/db)
        pool_size: Connection pool size
        pool_timeout: Connection timeout in seconds
        max_retries: Default max retries for queues
        visibility_timeout: Default visibility timeout

    Returns:
        Connected broker instance

    Example:
        broker = await create_broker_from_url(
            "postgresql://postgres:secret@localhost:5432/messaging"
        )
    """
    # Parse URL to extract components
    import urllib.parse

    parsed = urllib.parse.urlparse(url)

    if parsed.scheme not in ('postgres', 'postgresql'):
        raise ValueError(f"Invalid URL scheme: {parsed.scheme}")

    from .config import DatabaseConfig, QueueConfig, BrokerConfig

    db_config = DatabaseConfig(
        host=parsed.hostname or 'localhost',
        port=parsed.port or 5432,
        database=parsed.path.lstrip('/') if parsed.path else 'postgres',
        user=parsed.username or 'postgres',
        password=parsed.password or '',
        pool_size=pool_size,
        pool_timeout=pool_timeout
    )

    queue_config = QueueConfig(
        max_retries=max_retries,
        visibility_timeout=visibility_timeout
    )

    broker_config = BrokerConfig(
        database=db_config,
        queue=queue_config
    )

    broker = PostgresBroker(broker_config)
    await broker.connect()

    return broker
