"""
Complete end-to-end example using the broker.
"""

import asyncio
import logging

from examples.common_config import config
from postgres_messaging.broker import create_broker_from_url

logger = logging.getLogger(__name__)


async def producer_with_transactions() -> None:
    """Example using transactions for atomic operations."""
    connection_string = f"postgresql://{config.database.user}:{config.database.password}@{config.database.host}:{config.database.port}/{config.database.database}"

    # Note: create_broker_from_url returns a connected broker and can be used as a context manager
    async with await create_broker_from_url(connection_string) as broker:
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
                    "status": "pending",
                },
            )

            # Reserve inventory
            await producer.send(
                queue="inventory",
                payload={"action": "reserve", "sku": "ABC123", "quantity": 2, "order_id": 67890},
            )

            # Send notification
            await producer.send(
                queue="notifications",
                payload={
                    "type": "order_created",
                    "order_id": 67890,
                    "customer_email": "customer@example.com",
                },
            )

            # If any exception occurs here, all messages are rolled back
            # await something_that_might_fail()

        logger.info("Transaction committed successfully!")

        # Verify messages were created
        orders_queue = broker.queue("orders")
        size = await orders_queue.size()
        logger.info(f"Orders queue now has {size} messages")


if __name__ == "__main__":
    asyncio.run(producer_with_transactions())
