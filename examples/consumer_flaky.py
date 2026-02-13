"""
Complete end-to-end example using the broker.
"""

import asyncio
import logging
from typing import TYPE_CHECKING

from examples.common_config import TEST_QUEUE_NAME, config
from postgres_messaging.broker import create_broker

if TYPE_CHECKING:
    from postgres_messaging.interfaces import Message

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


async def consumer_flaky() -> None:
    """Example showing delayed messages and retry behavior."""

    async with create_broker(config) as broker:
        await broker.create_queue(TEST_QUEUE_NAME, max_retries=5)

        # Handler that fails occasionally
        failure_count = 0

        async def flaky_handler(message: Message) -> None:
            nonlocal failure_count
            failure_count += 1

            if failure_count < 3:
                logger.warning(f"Handler failed (attempt {message.attempt})")
                raise Exception("Simulated failure")

            logger.info(f"Handler succeeded on attempt {message.attempt}")

        consumer = broker.consumer()

        # This will retry the message automatically
        consumer_task = asyncio.create_task(
            consumer.consume(
                queue="scheduled_tasks",
                handler=flaky_handler,
                visibility_timeout=5,  # Short timeout for faster retries
            )
        )

        # Let it process
        await asyncio.sleep(20)

        await consumer.stop()
        await consumer_task


if __name__ == "__main__":
    asyncio.run(consumer_flaky())
