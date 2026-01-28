"""
Configuration types for the messaging library.
"""

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class DatabaseConfig:
    """
    PostgreSQL connection configuration.

    Attributes:
        host: Database host
        port: Database port
        database: Database name
        user: Database user
        password: Database password
        pool_size: Connection pool size
        pool_timeout: Connection timeout in seconds
    """
    host: str
    port: int
    database: str
    user: str
    password: str
    pool_size: int = 10
    pool_timeout: int = 30

    @classmethod
    def from_url(cls, url: str) -> 'DatabaseConfig':
        """Create configuration from PostgreSQL URL."""
        # Implementation would parse postgresql://user:pass@host:port/db
        raise NotImplementedError()


@dataclass(frozen=True)
class QueueConfig:
    """
    Queue behavior configuration.

    Attributes:
        max_retries: Maximum processing attempts before dead-letter
        retry_backoff: Backoff strategy for retries
        visibility_timeout: Default visibility timeout in seconds
        dead_letter_queue: Optional dead letter queue name
    """
    max_retries: int = 3
    retry_backoff: Literal["linear", "exponential"] = "exponential"
    visibility_timeout: int = 30
    dead_letter_queue: str | None = None


@dataclass(frozen=True)
class BrokerConfig:
    """
    Complete broker configuration.

    Attributes:
        database: Database connection settings
        queue: Default queue behavior settings
        enable_metrics: Enable metrics collection
    """
    database: DatabaseConfig
    queue: QueueConfig = QueueConfig()
    enable_metrics: bool = False
