from postgres_messaging import BrokerConfig, DatabaseConfig, QueueConfig

# Match docker-compose defaults
config = BrokerConfig(
    database=DatabaseConfig(
        host="localhost",
        port=5434,
        database="testdb",
        user="testuser",
        password="testpass",
        pool_size=20,
    ),
    queue=QueueConfig(max_retries=3, visibility_timeout=30),
)

TEST_QUEUE_NAME = "basic_usage_example_queue"
