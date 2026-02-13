# PostgreSQL Messaging Library

A simple, typed Python messaging library using PostgreSQL as both broker and persistence layer. Built for high reliability, real-time delivery, and developer productivity.

---

## 🤖 Agent Guidelines
- **Code Style**: Senior developer level. Keep it simple, clean, and maintainable.
- **Type Safety**: Mandatory strict typing for all functions and variables.
- **Approach**: Prefer functional programming and immutability (frozen dataclasses).
- **Testing**: 
    - **Unit Tests**: Check every edge case using mocks (fast).
    - **Integration Tests**: Focus on happy paths and major failure modes with a real database.
- **Complexity**: Avoid needless abstractions. Map logic directly to PostgreSQL features.

---

## 🏗️ Architecture & Flow

### Component Overview
```
┌───────────────────────────┐      ┌──────────────┐      ┌──────────────┐
│     Application Layer     │ ───► │   Producer   │ ───► │  PostgreSQL  │
│ (Handlers & Logic)        │ ◄─── │   Consumer   │ ◄─── │   (Broker)   │
└───────────────────────────┘      └──────────────┘      └──────────────┘
```

### Core Flow
1. **Send**: Producer inserts row into `messages` table (status=PENDING).
2. **Notify**: PostgreSQL trigger fires `NOTIFY` on the queue channel.
3. **Listen**: Consumer `LISTEN`s for notifications (no polling).
4. **Process**: Consumer fetches message using `FOR UPDATE SKIP LOCKED`, sets status=PROCESSING.
5. **Complete**: Handler succeeds -> status=COMPLETED.
6. **Retry**: Handler fails -> Increment attempt, apply exponential backoff, set `available_at`.
7. **Dead Letter**: After `max_retries` -> status=DEAD_LETTER (isolated from processing).

---

## 🚀 Quick Start

### 1. Prerequisites
- Python 3.14+ (managed via `asdf`)
- PostgreSQL 14+
- Poetry for dependency management

### 2. Installation
```bash
asdf install
poetry install
poetry shell
```

### 3. Usage Example
```python
from postgres_messaging import create_broker_from_url

async def main():
    broker = await create_broker_from_url("postgresql://user:pass@localhost/db")
    await broker.initialize_schema()
    
    # Send
    producer = broker.producer()
    await producer.send("tasks", {"data": 42})
    
    # Consume
    async def handler(msg): print(msg.payload)
    consumer = broker.consumer()
    await consumer.consume("tasks", handler)
```

---

## 🛠️ Developer Workflow

### Commands
- **Lint**: `./scripts/lint.sh` (Ruff + Mypy)
- **Format**: `./scripts/format.sh` (Ruff auto-fix)
- **All Tests**: `./scripts/run_tests.sh` (Runs unit + integration with Docker)
- **Unit Tests**: `./scripts/run_tests.sh unit` (Mocked, fast, no Docker)

### Project Structure
- `postgres_messaging/`: Core package (interfaces, broker, producer, consumer).
- `schema.sql`: Database schema and triggers.
- `examples/`: Comprehensive usage patterns.
- `tests/`: Unit and integration test suites.

---

## 📖 API & Features

### Core Interfaces
- **Broker**: Lifecycle and factory for producers/consumers.
- **Producer**: Atomic single/batch sends, optional `delay_seconds`.
- **Consumer**: Concurrent processing (`prefetch`), automatic retries.
- **Transaction**: ACID guarantees across multiple operations:
  ```python
  async with broker.transaction() as tx:
      await tx.producer().send("q1", payload)
      # Atomic: all or nothing
  ```

### Key Configuration
- **Database**: Host, port, pool size, SSL.
- **Queue**: `visibility_timeout`, `max_retries`.
- **Environment**: `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`.

### Dead Letter Handling
This library handles "Dead Letters" by status isolation. 
When a message exceeds its `max_retries` (configured per queue):
1. Its status is set to `dead_letter` in the database.
2. The error message that caused the final failure is stored in the `error` column.
3. The message is excluded from all future processing cycles.
You can monitor the number of dead letters via `queue.stats()`.

---

## ⚙️ Production Considerations
- **Connection Pooling**: Adjust `pool_size` based on concurrency needs.
- **Visibility Timeout**: Ensure it's longer than your slowest handler.
- **Monitoring**: Use `broker.health_check()` and `queue.stats()`.
