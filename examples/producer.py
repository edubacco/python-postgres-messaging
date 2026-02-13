#!/usr/bin/env python3
"""
Simple producer example.

- Connects to the local Postgres instance from docker-compose
- Ensures schema and queue exist
- Sends a single text message and exits

Usage:
  poetry run python examples/producer.py "Your message here"

Or if dependencies are installed in your environment:
  python3 examples/producer.py "Your message here"

If no message is provided, a default message is sent.
"""

import asyncio
import sys
from pathlib import Path

from examples.common_config import TEST_QUEUE_NAME, config

# Add project root to sys.path so we can import the package without installing it
sys.path.insert(0, str(Path(__file__).parent.parent.resolve()))

from postgres_messaging.broker import create_broker


def get_message_from_argv() -> str:
    if len(sys.argv) > 1:
        return " ".join(sys.argv[1:])
    return "Hello from producer!"


async def main() -> None:
    async with create_broker(config) as broker:
        # Ensure DB schema exists (idempotent)
        await broker.initialize_schema()

        # Ensure queue exists (idempotent)
        await broker.create_queue(TEST_QUEUE_NAME)

        # Get a producer
        producer = broker.producer()

        # Send one message with a simple text payload
        text: str = get_message_from_argv()
        message = await producer.send(queue=TEST_QUEUE_NAME, payload={"text": text})
        print(f"Sent message id={message.id} payload={message.payload}")


if __name__ == "__main__":
    asyncio.run(main())
