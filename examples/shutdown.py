"""
Usage examples for the PostgreSQL messaging library.
"""

import asyncio
import logging
from typing import TYPE_CHECKING

from examples.common_config import config
from postgres_messaging.broker import create_broker

if TYPE_CHECKING:
    from postgres_messaging.interfaces import Message

# Configure logging to see what's happening
logging.basicConfig(level=logging.INFO)


async def example_graceful_shutdown() -> None:
    """Example of graceful consumer shutdown using the Broker."""

    async with create_broker(config) as broker:

        async def handle_message(message: Message) -> None:
            print(f"Processing: {message.payload}")
            await asyncio.sleep(2)  # Simulate long-running task

        consumer = broker.consumer()

        # Start consumer in background
        consumer_task = asyncio.create_task(consumer.consume(queue="tasks", handler=handle_message))

        # Simulate running for a while
        await asyncio.sleep(10)

        # Graceful shutdown: wait for in-flight messages to complete
        print("Shutting down...")
        await consumer.stop()

        # Wait for consumer task to finish
        await consumer_task

        print("Shutdown complete")
