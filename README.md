# PostgreSQL Messaging Library

A simple, typed Python messaging library using PostgreSQL as both broker and persistence layer.

## Features

- **Type-Safe**: Full type hints and Protocol-based interfaces
- **Real-Time**: Uses PostgreSQL LISTEN/NOTIFY (no polling)
- **Simple**: Minimal abstractions, easy to understand
- **Reliable**: ACID transactions and automatic retries
- **Async**: Built on asyncio for concurrent processing
- **Functional**: Immutable messages and pure functions
- **Isolated**: Uses a dedicated `postgres_messaging` schema to avoid conflicts with your main application tables

## Architecture

The library is designed around clear, typed interfaces:

- **Message**: Immutable data structure with payload and metadata
- **Queue**: Named channel for message organization
- **Producer**: Sends messages to queues
- **Consumer**: Processes messages with handlers
- **Broker**: Manages connections and lifecycle
- **Transaction**: Atomic operations with ACID guarantees

See [ARCHITECTURE.md](ARCHITECTURE.md) for detailed design documentation.

## Core Interfaces

```python
# interfaces.py - All architectural contracts
from typing import Protocol, Callable, Awaitable

class Producer(Protocol):
    async def send(self, queue: str, payload: dict) -> Message: ...
    async def send_batch(self, queue: str, payloads: list[dict]) -> list[Message]: ...

class Consumer(Protocol):
    async def consume(self, queue: str, handler: MessageHandler) -> None: ...
    async def stop(self) -> None: ...

class Broker(Protocol):
    async def connect(self) -> None: ...
    async def disconnect(self) -> None: ...
    def producer(self) -> Producer: ...
    def consumer(self) -> Consumer: ...
    def queue(self, name: str) -> Queue: ...
```

## Quick Start

### Installation

```bash
# Install dependencies with poetry
poetry install

# Activate virtualenv
poetry shell
```

See [SETUP.md](SETUP.md) for detailed setup instructions.

### Basic Usage

```python
import asyncio
from broker import create_broker_from_url
from interfaces import Message

async def main():
    # Connect to database
    broker = await create_broker_from_url(
        "postgresql://postgres:secret@localhost:5432/messaging"
    )

    # Initialize schema (idempotent)
    await broker.initialize_schema()

    # Create queue
    await broker.create_queue("tasks")

    # Send message
    producer = broker.producer()
    msg = await producer.send(
        queue="tasks",
        payload={"action": "process", "data": 42}
    )
    print(f"Sent message: {msg.id}")

    # Consume messages
    async def handle_task(message: Message) -> None:
        print(f"Processing: {message.payload}")
        # Do work here...

    consumer = broker.consumer()
    await consumer.consume(
        queue="tasks",
        handler=handle_task,
        prefetch=5  # Process up to 5 messages concurrently
    )

asyncio.run(main())
```

### Using Transactions

```python
# All messages sent atomically
async with broker.transaction() as tx:
    producer = tx.producer()

    await producer.send(queue="orders", payload={...})
    await producer.send(queue="emails", payload={...})
    await producer.send(queue="inventory", payload={...})

    # If exception occurs, all messages are rolled back
```

## Project Structure

```
.
├── postgres_messaging/    # Main package
│   ├── __init__.py        # Package exports
│   ├── interfaces.py      # Core Protocol definitions
│   ├── config.py          # Configuration types
│   ├── exceptions.py      # Exception hierarchy
│   ├── broker.py          # Broker implementation ✓
│   ├── producer.py        # Producer implementation ✓
│   ├── consumer.py        # Consumer implementation ✓
│   ├── queue.py           # Queue implementation ✓
│   └── serialization.py   # Message serialization ✓
├── schema.sql             # Database schema ✓
├── ARCHITECTURE.md        # Detailed design docs
├── README.md              # This file
├── SETUP.md               # Setup guide
├── examples.py            # Usage examples
├── example_complete.py    # End-to-end example
├── .tool-versions         # Python & Poetry versions (asdf)
├── pyproject.toml         # Poetry configuration
└── poetry.lock            # Locked dependencies
```

## Design Principles

1. **Interfaces First**: Clear contracts defined before implementation
2. **Type Safety**: Every function and data structure is fully typed
3. **Simplicity**: Direct mapping to PostgreSQL features
4. **Immutability**: Messages and configs are frozen dataclasses
5. **Functional**: Pure functions and minimal side effects
6. **No Polling**: LISTEN/NOTIFY for real-time message delivery

## Features Implemented

✅ **Complete Implementation**:
- Typed interfaces using Protocol classes
- PostgreSQL broker with connection pooling
- Producer for sending messages (single and batch)
- Consumer with LISTEN/NOTIFY for real-time delivery
- Queue management and statistics
- Transaction support for atomic operations
- Automatic retry with exponential backoff
- Delayed message delivery
- Dead letter queue support
- Graceful shutdown
- Database schema with functions and triggers

## Examples

See the `examples.py` and `example_complete.py` files for comprehensive usage examples including:

- Basic producer/consumer
- Message filtering
- Retry logic with `@with_retry` decorator
- Delayed messages
- Transactional sends
- Queue management
- Graceful shutdown

## API Reference

### Broker

```python
broker = create_broker(config)
await broker.connect()
await broker.initialize_schema()

producer = broker.producer()
consumer = broker.consumer()
queue = broker.queue("name")
await broker.create_queue("name")
```

### Producer

```python
# Send single message
msg = await producer.send(queue="tasks", payload={...})

# Send with delay
msg = await producer.send(queue="tasks", payload={...}, delay_seconds=60)

# Send batch
msgs = await producer.send_batch(queue="tasks", payloads=[{...}, {...}])
```

### Consumer

```python
async def handler(message: Message) -> None:
    print(message.payload)

await consumer.consume(queue="tasks", handler=handler, prefetch=5)
await consumer.stop()  # Graceful shutdown
```

### Queue

```python
size = await queue.size()
stats = await queue.stats()
await queue.purge()
await queue.delete()
```

## Testing & Code Quality

The library includes a comprehensive test suite with 90%+ coverage and strict code quality checks.

### Run Tests

```bash
# Run all tests
./run_tests.sh

# Or directly with poetry
poetry run pytest

# Run with coverage
./run_tests.sh coverage
```

### Code Quality

```bash
# Run all quality checks (linting + type checking)
./scripts/lint.sh

# Auto-format and auto-fix issues
./scripts/format.sh

# Or run individual tools:
poetry run ruff check .           # Linting
poetry run ruff format .          # Formatting
poetry run mypy postgres_messaging # Type checking
```

See [tests/README.md](tests/README.md) for detailed testing documentation.

## Next Steps

Optional enhancements:
1. ✅ ~~Add comprehensive test suite~~ (Complete!)
2. Add metrics and observability
3. Add message priority support
4. Add message filtering at database level
5. Add compression for large payloads
6. Add partitioning for high scale

## Requirements

- Python 3.14+ (use asdf: `asdf install`)
- PostgreSQL 14+
- Poetry for dependency management
- asyncpg 0.31.0+ (async PostgreSQL driver)

## License

TBD
