#!/usr/bin/env python3
"""
Simple consumer example.

- Connects to the local Postgres instance from docker-compose
- Ensures schema and queue exist
- Listens for incoming messages and prints them

Usage:
  poetry run python examples/consumer.py

Or if dependencies are installed in your environment:
  python3 examples/consumer.py

Stop with Ctrl+C for a graceful shutdown.
"""

import asyncio
import contextlib
import logging
import signal
import sys
from typing import TYPE_CHECKING

from examples.common_config import TEST_QUEUE_NAME, config
from postgres_messaging.broker import create_broker

if TYPE_CHECKING:
    from postgres_messaging.interfaces import Message

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s", stream=sys.stdout
)
logger = logging.getLogger(__name__)


async def main() -> None:
    async with create_broker(config) as broker:
        # Ensure queue exists (idempotent)
        queue = await broker.create_queue(TEST_QUEUE_NAME)

        async def handle_message(message: Message) -> None:
            print(f"Processing message id={message.id} payload={message.payload}...")
            await asyncio.sleep(500 / 1000)  # Simulate long-running task
            print(f"Processed  message id={message.id}")

        consumer = broker.consumer()

        # Handle SIGINT and SIGTERM for graceful shutdown
        loop = asyncio.get_running_loop()
        stop_event = asyncio.Event()

        def signal_handler() -> None:
            print("\nStopping consumer...")
            stop_event.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            # Signal handlers are not implemented on all platforms (e.g. Windows)
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, signal_handler)

        # Start consuming in a task
        consume_task = asyncio.create_task(
            consumer.consume(
                queue=queue.name,
                handler=handle_message,
            )
        )

        print(f"Consumer started on queue: {TEST_QUEUE_NAME}")
        print("Press Ctrl+C to stop")

        # Check queue stats
        stats = await queue.stats()
        logger.info(f"queue stats: {stats}")

        # Wait until stop_event is set
        with contextlib.suppress(asyncio.CancelledError):
            await stop_event.wait()

        # Stop consumer and wait for task
        await consumer.stop()
        await consume_task


if __name__ == "__main__":
    asyncio.run(main())
