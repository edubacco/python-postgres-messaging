"""
Usage examples for the PostgreSQL messaging library.
"""

import asyncio
import asyncpg
from typing import Any

from postgres_messaging.interfaces import Message
from postgres_messaging.producer import PostgresProducer
from postgres_messaging.consumer import PostgresConsumer, with_retry, filter_messages
from postgres_messaging.queue import PostgresQueue, create_queue_if_not_exists


async def example_basic_usage():
    """Basic producer and consumer example."""

    # Create connection pool
    pool = await asyncpg.create_pool(
        host="localhost",
        port=5432,
        database="messaging",
        user="postgres",
        password="secret",
        min_size=5,
        max_size=20
    )

    try:
        # Create queue
        queue = await create_queue_if_not_exists(
            pool,
            "tasks",
            max_retries=3,
            visibility_timeout=30
        )

        print(f"Queue '{queue.name}' ready")

        # Producer: Send messages
        producer = PostgresProducer(pool)

        message = await producer.send(
            queue="tasks",
            payload={"action": "process_order", "order_id": 12345}
        )
        print(f"Sent message: {message.id}")

        # Send batch
        messages = await producer.send_batch(
            queue="tasks",
            payloads=[
                {"action": "send_email", "to": "user1@example.com"},
                {"action": "send_email", "to": "user2@example.com"},
            ]
        )
        print(f"Sent {len(messages)} messages in batch")

        # Consumer: Process messages
        async def handle_task(message: Message) -> None:
            action = message.payload.get("action")
            print(f"Processing {action}: {message.payload}")
            # Simulate work
            await asyncio.sleep(0.5)
            print(f"Completed {action}")

        consumer = PostgresConsumer(pool, max_retries=3)

        # Start consuming (this blocks)
        await consumer.consume(
            queue="tasks",
            handler=handle_task,
            prefetch=5  # Process up to 5 messages concurrently
        )

    finally:
        await pool.close()


async def example_with_retry():
    """Example using the with_retry decorator."""

    pool = await asyncpg.create_pool(
        host="localhost",
        database="messaging",
        user="postgres",
        password="secret"
    )

    try:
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
            backoff_base=2.0  # 2s, 4s, 8s
        )

        consumer = PostgresConsumer(pool)
        await consumer.consume(
            queue="tasks",
            handler=handler_with_retry,
            prefetch=10
        )

    finally:
        await pool.close()


async def example_message_filtering():
    """Example using message filtering."""

    pool = await asyncpg.create_pool(
        host="localhost",
        database="messaging",
        user="postgres",
        password="secret"
    )

    try:
        # Only process high-priority messages
        @filter_messages(lambda msg: msg.payload.get("priority") == "high")
        async def handle_high_priority(message: Message) -> None:
            print(f"Processing high priority: {message.payload}")

        # Only process messages for specific user
        @filter_messages(lambda msg: msg.payload.get("user_id") == 42)
        async def handle_user_messages(message: Message) -> None:
            print(f"Processing for user 42: {message.payload}")

        consumer = PostgresConsumer(pool)
        await consumer.consume(
            queue="tasks",
            handler=handle_high_priority,
            prefetch=5
        )

    finally:
        await pool.close()


async def example_queue_management():
    """Example of queue operations."""

    pool = await asyncpg.create_pool(
        host="localhost",
        database="messaging",
        user="postgres",
        password="secret"
    )

    try:
        # Create queue
        queue = await create_queue_if_not_exists(
            pool,
            "emails",
            max_retries=5,
            visibility_timeout=60,
            dead_letter_queue="emails_dlq"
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

    finally:
        await pool.close()


async def example_delayed_messages():
    """Example of delayed message delivery."""

    pool = await asyncpg.create_pool(
        host="localhost",
        database="messaging",
        user="postgres",
        password="secret"
    )

    try:
        producer = PostgresProducer(pool)

        # Send message that becomes available in 5 minutes
        message = await producer.send(
            queue="scheduled_tasks",
            payload={"action": "send_reminder", "user_id": 123},
            delay_seconds=300  # 5 minutes
        )
        print(f"Scheduled message {message.id} for later delivery")

    finally:
        await pool.close()


async def example_transactional_send():
    """Example of sending messages within a transaction."""

    pool = await asyncpg.create_pool(
        host="localhost",
        database="messaging",
        user="postgres",
        password="secret"
    )

    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                # Use transaction-bound producer
                producer = PostgresProducer(pool, connection=conn)

                # All sends are atomic - either all succeed or all rollback
                await producer.send(
                    queue="orders",
                    payload={"order_id": 1, "status": "created"}
                )
                await producer.send(
                    queue="emails",
                    payload={"to": "user@example.com", "type": "order_confirmation"}
                )
                await producer.send(
                    queue="inventory",
                    payload={"product_id": 42, "action": "reserve"}
                )

                # If this raises an exception, all messages are rolled back
                # await some_operation_that_might_fail()

        print("All messages sent atomically")

    finally:
        await pool.close()


async def example_graceful_shutdown():
    """Example of graceful consumer shutdown."""

    pool = await asyncpg.create_pool(
        host="localhost",
        database="messaging",
        user="postgres",
        password="secret"
    )

    try:
        async def handle_message(message: Message) -> None:
            print(f"Processing: {message.payload}")
            await asyncio.sleep(2)  # Simulate long-running task

        consumer = PostgresConsumer(pool)

        # Start consumer in background
        consumer_task = asyncio.create_task(
            consumer.consume(queue="tasks", handler=handle_message, prefetch=10)
        )

        # Simulate running for a while
        await asyncio.sleep(10)

        # Graceful shutdown: wait for in-flight messages to complete
        print("Shutting down...")
        await consumer.stop()

        # Wait for consumer task to finish
        await consumer_task

        print("Shutdown complete")

    finally:
        await pool.close()


if __name__ == "__main__":
    # Run example
    asyncio.run(example_basic_usage())
