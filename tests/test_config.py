"""
Tests for configuration classes.
"""

import pytest

from postgres_messaging.config import DatabaseConfig, QueueConfig, BrokerConfig


class TestDatabaseConfig:
    """Tests for DatabaseConfig class."""

    def test_database_config_initialization(self):
        """Test creating database configuration."""
        config = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass",
            pool_size=10,
            pool_timeout=30
        )

        assert config.host == "localhost"
        assert config.port == 5432
        assert config.database == "testdb"
        assert config.user == "testuser"
        assert config.password == "testpass"
        assert config.pool_size == 10
        assert config.pool_timeout == 30

    def test_database_config_defaults(self):
        """Test database configuration with defaults."""
        config = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        assert config.pool_size == 10
        assert config.pool_timeout == 30

    def test_database_config_immutable(self):
        """Test that database config is immutable."""
        config = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        with pytest.raises(Exception):  # FrozenInstanceError or AttributeError
            config.host = "newhost"

    def test_database_config_equality(self):
        """Test database config equality."""
        config1 = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        config2 = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        assert config1 == config2

    def test_database_config_not_equal(self):
        """Test database config inequality."""
        config1 = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        config2 = DatabaseConfig(
            host="otherhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        assert config1 != config2


class TestQueueConfig:
    """Tests for QueueConfig class."""

    def test_queue_config_initialization(self):
        """Test creating queue configuration."""
        config = QueueConfig(
            max_retries=5,
            retry_backoff="exponential",
            visibility_timeout=60,
            dead_letter_queue="dlq"
        )

        assert config.max_retries == 5
        assert config.retry_backoff == "exponential"
        assert config.visibility_timeout == 60
        assert config.dead_letter_queue == "dlq"

    def test_queue_config_defaults(self):
        """Test queue configuration with defaults."""
        config = QueueConfig()

        assert config.max_retries == 3
        assert config.retry_backoff == "exponential"
        assert config.visibility_timeout == 30
        assert config.dead_letter_queue is None

    def test_queue_config_linear_backoff(self):
        """Test queue config with linear backoff."""
        config = QueueConfig(retry_backoff="linear")

        assert config.retry_backoff == "linear"

    def test_queue_config_immutable(self):
        """Test that queue config is immutable."""
        config = QueueConfig()

        with pytest.raises(Exception):  # FrozenInstanceError or AttributeError
            config.max_retries = 10

    def test_queue_config_equality(self):
        """Test queue config equality."""
        config1 = QueueConfig(max_retries=5, visibility_timeout=60)
        config2 = QueueConfig(max_retries=5, visibility_timeout=60)

        assert config1 == config2


class TestBrokerConfig:
    """Tests for BrokerConfig class."""

    def test_broker_config_initialization(self):
        """Test creating broker configuration."""
        db_config = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        queue_config = QueueConfig(
            max_retries=5,
            visibility_timeout=60
        )

        config = BrokerConfig(
            database=db_config,
            queue=queue_config,
            enable_metrics=True
        )

        assert config.database == db_config
        assert config.queue == queue_config
        assert config.enable_metrics is True

    def test_broker_config_defaults(self):
        """Test broker configuration with defaults."""
        db_config = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        config = BrokerConfig(database=db_config)

        assert isinstance(config.queue, QueueConfig)
        assert config.enable_metrics is False

    def test_broker_config_immutable(self):
        """Test that broker config is immutable."""
        db_config = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        config = BrokerConfig(database=db_config)

        with pytest.raises(Exception):  # FrozenInstanceError or AttributeError
            config.enable_metrics = True

    def test_broker_config_nested_access(self):
        """Test accessing nested configuration."""
        db_config = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        queue_config = QueueConfig(max_retries=5)

        config = BrokerConfig(database=db_config, queue=queue_config)

        assert config.database.host == "localhost"
        assert config.queue.max_retries == 5

    def test_broker_config_equality(self):
        """Test broker config equality."""
        db_config = DatabaseConfig(
            host="localhost",
            port=5432,
            database="testdb",
            user="testuser",
            password="testpass"
        )

        config1 = BrokerConfig(database=db_config)
        config2 = BrokerConfig(database=db_config)

        assert config1 == config2
