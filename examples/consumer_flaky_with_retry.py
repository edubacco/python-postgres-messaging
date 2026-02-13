import asyncio

from examples.common_config import config
from postgres_messaging import Message, create_broker


async def consumer_flaky_with_retry() -> None:
    """Example using the with_retry decorator with the Broker."""

    from postgres_messaging.consumer import with_retry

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


if __name__ == "__main__":
    # Run example
    asyncio.run(consumer_flaky_with_retry())
