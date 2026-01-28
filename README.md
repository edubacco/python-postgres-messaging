# PostgreSQL Messaging Library

A simple, typed Python messaging library using PostgreSQL as both broker and persistence layer.

## Features

- **Type-Safe**: Full type hints and Protocol-based interfaces
- **Real-Time**: Uses PostgreSQL LISTEN/NOTIFY (no polling)
- **Simple**: Minimal abstractions, easy to understand
- **Reliable**: ACID transactions and automatic retries
- **Async**: Built on asyncio for concurrent processing
- **Functional**: Immutable messages and pure functions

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

```python
from interfaces import Message
from config import DatabaseConfig, BrokerConfig

# Configure
config = BrokerConfig(
    database=DatabaseConfig(
        host="localhost",
        database="messaging",
        user="postgres",
        password="secret"
    )
)

# Connect
broker = create_broker(config)
await broker.connect()

# Create queue
await broker.create_queue("tasks")

# Produce
producer = broker.producer()
msg = await producer.send(
    queue="tasks",
    payload={"action": "process", "data": 42}
)

# Consume
async def handle_task(message: Message) -> None:
    print(f"Processing: {message.payload}")

consumer = broker.consumer()
await consumer.consume(queue="tasks", handler=handle_task)
```

## Project Structure

```
.
├── interfaces.py       # Core Protocol definitions
├── config.py          # Configuration types
├── exceptions.py      # Exception hierarchy
├── ARCHITECTURE.md    # Detailed design docs
└── README.md          # This file

# To be implemented:
├── broker.py          # Broker implementation
├── producer.py        # Producer implementation
├── consumer.py        # Consumer implementation
├── queue.py           # Queue implementation
├── transaction.py     # Transaction implementation
└── schema.sql         # Database schema
```

## Design Principles

1. **Interfaces First**: Clear contracts defined before implementation
2. **Type Safety**: Every function and data structure is fully typed
3. **Simplicity**: Direct mapping to PostgreSQL features
4. **Immutability**: Messages and configs are frozen dataclasses
5. **Functional**: Pure functions and minimal side effects
6. **No Polling**: LISTEN/NOTIFY for real-time message delivery

## Next Steps

This initial setup provides:
- Clear interface definitions (interfaces.py)
- Configuration types (config.py)
- Exception hierarchy (exceptions.py)
- Architectural documentation (ARCHITECTURE.md)

To complete the implementation:
1. Implement the Broker class
2. Implement Producer and Consumer
3. Create database schema and migrations
4. Add tests for each component
5. Add metrics and observability
6. Write usage examples

## Requirements

- Python 3.11+
- PostgreSQL 14+
- asyncpg (async PostgreSQL driver)

## License

TBD
