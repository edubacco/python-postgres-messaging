"""
Usage examples for the PostgreSQL messaging library.
"""

import asyncio
import logging
from typing import TYPE_CHECKING

from postgres_messaging.broker import create_broker
from postgres_messaging.config import BrokerConfig, DatabaseConfig

if TYPE_CHECKING:
    from postgres_messaging.interfaces import Message

# Configure logging to see what's happening
logging.basicConfig(level=logging.INFO)


async def example_basic_usage() -> None:
    """Basic usage example with the Broker."""

    config = BrokerConfig(
        database=DatabaseConfig(
            host="localhost", database="messaging", user="postgres", password="secret"
        )
    )

    async with create_broker(config) as broker:
        # 1. Ensure queue exists
        await broker.create_queue("tasks")

        # 2. Send a message
        producer = broker.producer()
        await producer.send(queue="tasks", payload={"task": "process_data", "id": 123})

        # 3. Consume messages
        async def handle_message(message: Message) -> None:
            print(f"Received: {message.payload}")

        consumer = broker.consumer()
        # Start consuming in background
        consume_task = asyncio.create_task(consumer.consume(queue="tasks", handler=handle_message))

        # Wait a bit
        await asyncio.sleep(2)

        # 4. Stop gracefully
        await consumer.stop()
        await consume_task


async def example_with_retry() -> None:
    """Example using the with_retry decorator with the Broker."""

    from postgres_messaging.consumer import with_retry

    config = BrokerConfig(
        database=DatabaseConfig(
            host="localhost", database="messaging", user="postgres", password="secret"
        )
    )

    async with create_broker(config) as broker:
        # Define handler that might fail
        async def unreliable_handler(message: Message) -> None:
            import random

            if random.random() < 0.3:  # 30% failure rate
                raise Exception("Random failure!")
            print(f"Successfully processed: {message.payload}")

        # Wrap with retry logic
        handler_with_retry = with_retry(
            unreliable_handler,
            max_attempts=3,
            backoff_base=2.0,  # 2s, 4s, 8s
        )

        consumer = broker.consumer()
        consume_task = asyncio.create_task(
            consumer.consume(queue="tasks", handler=handler_with_retry)
        )

        await asyncio.sleep(5)
        await consumer.stop()
        await consume_task


async def example_message_filtering() -> None:
    """Example using message filtering with the Broker."""

    config = BrokerConfig(
        database=DatabaseConfig(
            host="localhost", database="messaging", user="postgres", password="secret"
        )
    )

    async with create_broker(config) as broker:
        # Only process orders
        async def handle_orders(message: Message) -> None:
            if message.payload.get("type") == "order":
                print(f"Processing order: {message.payload}")

        consumer = broker.consumer()
        consume_task = asyncio.create_task(consumer.consume(queue="tasks", handler=handle_orders))

        await asyncio.sleep(5)
        await consumer.stop()
        await consume_task


async def example_queue_management() -> None:
    """Example of queue operations using the Broker."""

    config = BrokerConfig(
        database=DatabaseConfig(
            host="localhost", database="messaging", user="postgres", password="secret"
        )
    )

    async with create_broker(config) as broker:
        # Create queue
        queue = await broker.create_queue(
            "emails", max_retries=5, visibility_timeout=60, dead_letter_queue="emails_dlq"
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


async def example_delayed_messages() -> None:
    """Example of delayed message delivery using the Broker."""

    config = BrokerConfig(
        database=DatabaseConfig(
            host="localhost", database="messaging", user="postgres", password="secret"
        )
    )

    async with create_broker(config) as broker:
        producer = broker.producer()

        # Send message that becomes available in 5 minutes
        message = await producer.send(
            queue="scheduled_tasks",
            payload={"action": "send_reminder", "user_id": 123},
            delay_seconds=300,  # 5 minutes
        )
        print(f"Scheduled message {message.id} for later delivery")


async def example_transactional_send() -> None:
    """Example of sending messages within a transaction using the Broker."""

    config = BrokerConfig(
        database=DatabaseConfig(
            host="localhost", database="messaging", user="postgres", password="secret"
        )
    )

    async with create_broker(config) as broker:
        async with broker.transaction() as tx:
            # Use transaction-bound producer
            producer = tx.producer()

            # All sends are atomic - either all succeed or all rollback
            await producer.send(queue="orders", payload={"order_id": 1, "status": "created"})
            await producer.send(
                queue="emails", payload={"to": "user@example.com", "type": "order_confirmation"}
            )
            await producer.send(queue="inventory", payload={"product_id": 42, "action": "reserve"})

            # If this raises an exception, all messages are rolled back
            # await some_operation_that_might_fail()

        print("All messages sent atomically")


async def example_graceful_shutdown() -> None:
    """Example of graceful consumer shutdown using the Broker."""

    config = BrokerConfig(
        database=DatabaseConfig(
            host="localhost", database="messaging", user="postgres", password="secret"
        )
    )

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


if __name__ == "__main__":
    # Run example
    asyncio.run(example_basic_usage())
