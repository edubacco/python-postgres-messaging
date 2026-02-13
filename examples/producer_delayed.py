"""
Complete end-to-end example using the broker.
"""

import asyncio
import logging

from examples.common_config import config
from postgres_messaging.broker import create_broker

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


async def example_delayed() -> None:
    """Example showing delayed messages and retry behavior."""

    async with create_broker(config) as broker:
        await broker.initialize_schema()
        await broker.create_queue("scheduled_tasks", max_retries=5)

        producer = broker.producer()

        # Send delayed message (available in 10 seconds)
        await producer.send(
            queue="scheduled_tasks",
            payload={"task": "send_reminder", "user_id": 123},
            delay_seconds=10,
        )
        logger.info("Scheduled message for 10 seconds from now")


if __name__ == "__main__":
    asyncio.run(example_delayed())
