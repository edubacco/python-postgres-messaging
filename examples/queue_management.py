"""
Usage examples for the PostgreSQL messaging library.
"""

import asyncio
import logging

from examples.common_config import TEST_QUEUE_NAME, config
from postgres_messaging.broker import create_broker

# Configure logging to see what's happening
logging.basicConfig(level=logging.INFO)


async def queue_management() -> None:
    """Example of queue operations using the Broker."""

    async with create_broker(config) as broker:
        # Create queue
        queue = await broker.create_queue(
            TEST_QUEUE_NAME, max_retries=5, visibility_timeout=60, dead_letter_queue="emails_dlq"
        )

        # Check queue size
        size = await queue.size()
        print(f"Queue has {size} pending messages")

        # Get detailed statistics
        stats = await queue.stats()
        print(f"Stats: {stats}")
        # Output: {'pending': 10, 'processing': 2, 'failed': 1, 'completed': 100, 'dead_letter': 3}

        # Purge queue (remove all messages)
        removed = await queue.purge()
        print(f"Removed {removed} messages")

        # Check if queue exists
        exists = await queue.exists()
        print(f"Queue exists: {exists}")


if __name__ == "__main__":
    asyncio.run(queue_management())
