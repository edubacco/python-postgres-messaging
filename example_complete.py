"""
Complete end-to-end example using the broker.
"""

import asyncio
import logging

from postgres_messaging.config import DatabaseConfig, QueueConfig, BrokerConfig
from postgres_messaging.broker import create_broker, create_broker_from_url
from postgres_messaging.interfaces import Message


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)


async def example_with_broker():
    """Complete example using the broker abstraction."""

    # Method 1: Create broker from config
    config = BrokerConfig(
        database=DatabaseConfig(
            host="localhost",
            port=5432,
            database="messaging",
            user="postgres",
            password="secret",
            pool_size=10
        ),
        queue=QueueConfig(
            max_retries=3,
            visibility_timeout=30
        )
    )

    broker = create_broker(config)

    try:
        # Connect to database
        await broker.connect()

        # Initialize schema (idempotent, safe to call multiple times)
        await broker.initialize_schema()

        # Health check
        health = await broker.health_check()
        logger.info(f"Broker health: {health}")

        # Create queues
        orders_queue = await broker.create_queue("orders")
        emails_queue = await broker.create_queue("emails")
        logger.info(f"Created queues: {orders_queue.name}, {emails_queue.name}")

        # Create producer
        producer = broker.producer()

        # Send some messages
        logger.info("Sending messages...")
        await producer.send(
            queue="orders",
            payload={
                "order_id": 12345,
                "customer": "John Doe",
                "total": 99.99
            }
        )

        await producer.send_batch(
            queue="emails",
            payloads=[
                {"to": "user1@example.com", "subject": "Welcome!"},
                {"to": "user2@example.com", "subject": "Thank you!"},
                {"to": "user3@example.com", "subject": "Order confirmed"},
            ]
        )

        logger.info("Messages sent successfully")

        # Create consumer and process messages
        async def process_order(message: Message) -> None:
            order = message.payload
            logger.info(f"Processing order {order['order_id']} for {order['customer']}")
            await asyncio.sleep(0.5)  # Simulate processing
            logger.info(f"Order {order['order_id']} completed")

        async def process_email(message: Message) -> None:
            email = message.payload
            logger.info(f"Sending email to {email['to']}: {email['subject']}")
            await asyncio.sleep(0.2)  # Simulate sending
            logger.info(f"Email sent to {email['to']}")

        # Start consumers
        orders_consumer = broker.consumer()
        emails_consumer = broker.consumer()

        # Process in background
        orders_task = asyncio.create_task(
            orders_consumer.consume(
                queue="orders",
                handler=process_order,
                prefetch=2
            )
        )

        emails_task = asyncio.create_task(
            emails_consumer.consume(
                queue="emails",
                handler=process_email,
                prefetch=5
            )
        )

        # Let them process for a bit
        await asyncio.sleep(3)

        # Check queue stats
        orders_stats = await orders_queue.stats()
        emails_stats = await emails_queue.stats()

        logger.info(f"Orders queue stats: {orders_stats}")
        logger.info(f"Emails queue stats: {emails_stats}")

        # Graceful shutdown
        logger.info("Shutting down consumers...")
        await orders_consumer.stop()
        await emails_consumer.stop()

        # Wait for tasks to complete
        await asyncio.gather(orders_task, emails_task, return_exceptions=True)

        logger.info("All done!")

    finally:
        await broker.disconnect()


async def example_with_transactions():
    """Example using transactions for atomic operations."""

    # Method 2: Create broker from URL
    broker = await create_broker_from_url(
        "postgresql://postgres:secret@localhost:5432/messaging"
    )

    try:
        await broker.initialize_schema()

        # Create queue
        await broker.create_queue("orders")
        await broker.create_queue("inventory")
        await broker.create_queue("notifications")

        logger.info("Creating order with transaction...")

        # All these operations are atomic
        async with broker.transaction() as tx:
            producer = tx.producer()

            # Create order
            await producer.send(
                queue="orders",
                payload={
                    "order_id": 67890,
                    "items": [{"sku": "ABC123", "qty": 2}],
                    "status": "pending"
                }
            )

            # Reserve inventory
            await producer.send(
                queue="inventory",
                payload={
                    "action": "reserve",
                    "sku": "ABC123",
                    "quantity": 2,
                    "order_id": 67890
                }
            )

            # Send notification
            await producer.send(
                queue="notifications",
                payload={
                    "type": "order_created",
                    "order_id": 67890,
                    "customer_email": "customer@example.com"
                }
            )

            # If any exception occurs here, all messages are rolled back
            # await something_that_might_fail()

        logger.info("Transaction committed successfully!")

        # Verify messages were created
        orders_queue = broker.queue("orders")
        size = await orders_queue.size()
        logger.info(f"Orders queue now has {size} messages")

    finally:
        await broker.disconnect()


async def example_with_context_manager():
    """Example using broker as context manager."""

    config = BrokerConfig(
        database=DatabaseConfig(
            host="localhost",
            port=5432,
            database="messaging",
            user="postgres",
            password="secret"
        )
    )

    # Automatically connects and disconnects
    async with create_broker(config) as broker:
        await broker.initialize_schema()

        # Create queue
        queue = await broker.create_queue("tasks")

        # Send message
        producer = broker.producer()
        msg = await producer.send(
            queue="tasks",
            payload={"task": "cleanup", "priority": "low"}
        )

        logger.info(f"Sent message {msg.id}")

        # Check stats
        stats = await queue.stats()
        logger.info(f"Queue stats: {stats}")

    # Broker automatically disconnected here


async def example_delayed_and_retry():
    """Example showing delayed messages and retry behavior."""

    async with await create_broker_from_url(
        "postgresql://postgres:secret@localhost:5432/messaging"
    ) as broker:

        await broker.initialize_schema()
        await broker.create_queue("scheduled_tasks", max_retries=5)

        producer = broker.producer()

        # Send delayed message (available in 10 seconds)
        await producer.send(
            queue="scheduled_tasks",
            payload={"task": "send_reminder", "user_id": 123},
            delay_seconds=10
        )

        logger.info("Scheduled message for 10 seconds from now")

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
                prefetch=1,
                visibility_timeout=5  # Short timeout for faster retries
            )
        )

        # Let it process
        await asyncio.sleep(20)

        await consumer.stop()
        await consumer_task


if __name__ == "__main__":
    # Run examples
    logger.info("=== Example 1: Complete workflow ===")
    asyncio.run(example_with_broker())

    logger.info("\n=== Example 2: Transactions ===")
    asyncio.run(example_with_transactions())

    logger.info("\n=== Example 3: Context manager ===")
    asyncio.run(example_with_context_manager())

    logger.info("\n=== Example 4: Delayed messages and retry ===")
    asyncio.run(example_delayed_and_retry())
