"""Integration tests for transaction operations."""

import asyncio
import pytest

from postgres_messaging import PostgresBroker


class TestTransactions:
    """Test transaction atomicity."""

    @pytest.mark.asyncio
    async def test_transaction_commit_success(self, broker: PostgresBroker) -> None:
        """Test transaction commits all messages on success."""
        # Create two queues
        queue1 = await broker.create_queue("tx_queue_1")
        queue2 = await broker.create_queue("tx_queue_2")

        try:
            # Send messages in transaction
            async with broker.transaction() as tx:
                producer = tx.producer()
                await producer.send(queue="tx_queue_1", payload={"order": "A"})
                await producer.send(queue="tx_queue_2", payload={"order": "B"})

            # Verify both messages were committed
            received_1 = []
            received_2 = []

            async def handler_1(msg):
                received_1.append(msg)
                await asyncio.sleep(0.1)

            async def handler_2(msg):
                received_2.append(msg)
                await asyncio.sleep(0.1)

            # Use separate consumers for separate queues
            consumer1 = broker.consumer()
            consumer2 = broker.consumer()
            
            # Start consumers in background and wait a bit
            t1 = asyncio.create_task(consumer1.consume(queue="tx_queue_1", handler=handler_1))
            t2 = asyncio.create_task(consumer2.consume(queue="tx_queue_2", handler=handler_2))
            
            # Wait for messages to be processed
            for _ in range(20):
                if len(received_1) > 0 and len(received_2) > 0:
                    break
                await asyncio.sleep(0.1)

            await consumer1.stop()
            await consumer2.stop()
            await t1
            await t2

            assert len(received_1) == 1
            assert received_1[0].payload == {"order": "A"}

            assert len(received_2) == 1
            assert received_2[0].payload == {"order": "B"}

        finally:
            # Cleanup queues
            await queue1.delete()
            await queue2.delete()

    @pytest.mark.asyncio
    async def test_transaction_rollback_on_error(self, broker: PostgresBroker) -> None:
        """Test transaction rolls back all messages on error."""
        # Create queue
        queue = await broker.create_queue("tx_rollback_queue")

        try:
            # Try to send messages in transaction but raise error
            with pytest.raises(ValueError):
                async with broker.transaction() as tx:
                    producer = tx.producer()
                    await producer.send(
                        queue="tx_rollback_queue", payload={"order": "X"}
                    )
                    raise ValueError("Simulated error")

            # Verify no messages were committed
            received = []
            async def handler(msg):
                received.append(msg)

            consumer = broker.consumer()
            task = asyncio.create_task(consumer.consume(queue="tx_rollback_queue", handler=handler))
            
            # Wait a bit to ensure no message is received
            await asyncio.sleep(0.5)
            await consumer.stop()
            await task

            assert len(received) == 0

        finally:
            # Cleanup queue
            await queue.delete()

    @pytest.mark.asyncio
    async def test_transaction_multiple_messages_to_same_queue(
        self, broker: PostgresBroker
    ) -> None:
        """Test transaction with multiple messages to the same queue."""
        queue = await broker.create_queue("tx_multi_queue")

        try:
            # Send multiple messages in transaction
            async with broker.transaction() as tx:
                producer = tx.producer()
                for i in range(5):
                    await producer.send(
                        queue="tx_multi_queue", payload={"order": i}
                    )

            # Verify all messages were committed
            received = []
            async def handler(msg):
                received.append(msg)

            consumer = broker.consumer()
            task = asyncio.create_task(consumer.consume(queue="tx_multi_queue", handler=handler))
            
            # Wait for all messages
            for _ in range(20):
                if len(received) == 5:
                    break
                await asyncio.sleep(0.1)

            await consumer.stop()
            await task

            assert len(received) == 5
            orders = sorted([m.payload["order"] for m in received])
            assert orders == list(range(5))

        finally:
            # Cleanup queue
            await queue.delete()
