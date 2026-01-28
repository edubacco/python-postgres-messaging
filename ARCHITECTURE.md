# Architecture Overview

This document describes the architecture of the PostgreSQL messaging library.

## Core Principles

1. **Type Safety**: All interfaces use Python type hints and Protocol classes
2. **Simplicity**: Minimal abstractions that map directly to PostgreSQL features
3. **Functional**: Immutable data structures and pure functions where applicable
4. **Async First**: Built on asyncio for concurrent message processing
5. **PostgreSQL Native**: Leverages LISTEN/NOTIFY for real-time delivery

## Component Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    Application Layer                     │
│              (Your message handlers)                     │
└───────────────┬─────────────────────────┬───────────────┘
                │                         │
                ▼                         ▼
         ┌─────────────┐          ┌─────────────┐
         │  Producer   │          │  Consumer   │
         └──────┬──────┘          └──────┬──────┘
                │                        │
                └────────┬───────────────┘
                         ▼
                  ┌─────────────┐
                  │   Broker    │
                  └──────┬──────┘
                         │
          ┌──────────────┼──────────────┐
          ▼              ▼              ▼
    ┌─────────┐    ┌─────────┐    ┌─────────┐
    │ Queue A │    │ Queue B │    │ Queue N │
    └─────────┘    └─────────┘    └─────────┘
          │              │              │
          └──────────────┴──────────────┘
                         ▼
                  ┌─────────────┐
                  │ PostgreSQL  │
                  │  (Broker +  │
                  │ Persistence)│
                  └─────────────┘
```

## Core Interfaces

### Message
Immutable data structure representing a unit of work:
- `id`: Unique identifier (UUID)
- `queue`: Target queue name
- `payload`: JSON-serializable data
- `status`: Lifecycle state (pending, processing, completed, failed)
- `attempt`: Retry counter
- `created_at`: Timestamp
- `error`: Optional error message

### Queue
Named channel for message organization:
- Backed by PostgreSQL table
- Supports FIFO ordering
- Visibility timeout for processing isolation
- Dead-letter queue for failed messages

### Producer
Sends messages to queues:
- Atomic single and batch operations
- Optional delayed delivery
- Transactional support
- Returns created message with assigned ID

### Consumer
Processes messages from queues:
- Uses LISTEN/NOTIFY for real-time delivery
- Configurable concurrency (prefetch)
- Automatic retry with backoff
- Graceful shutdown

### Broker
Central coordinator:
- Connection pool management
- Queue lifecycle (create, delete, purge)
- Factory for producers and consumers
- Transaction support

### Transaction
ACID guarantees for operations:
- Groups multiple sends atomically
- Integrates with application transactions
- Automatic rollback on errors

## PostgreSQL Schema

### Messages Table
```sql
CREATE TABLE messages (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    queue VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL,
    attempt INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT NOW(),
    available_at TIMESTAMP DEFAULT NOW(),
    processed_at TIMESTAMP,
    error TEXT,
    INDEX idx_queue_status_available (queue, status, available_at)
);
```

### LISTEN/NOTIFY
```sql
-- Trigger on INSERT to notify consumers
CREATE OR REPLACE FUNCTION notify_message()
RETURNS TRIGGER AS $$
BEGIN
    PERFORM pg_notify('queue:' || NEW.queue, NEW.id::text);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER message_notify
AFTER INSERT ON messages
FOR EACH ROW
EXECUTE FUNCTION notify_message();
```

## Message Flow

### Sending a Message
1. Producer receives `payload` and `queue` name
2. Inserts row into `messages` table with status=PENDING
3. PostgreSQL trigger fires, sends NOTIFY event
4. Returns Message object with assigned ID

### Consuming a Message
1. Consumer issues `LISTEN queue:name` on connection
2. Waits for NOTIFY events (no polling!)
3. On notification, fetches message with FOR UPDATE SKIP LOCKED
4. Updates status=PROCESSING, sets visibility timeout
5. Calls handler function
6. On success: Updates status=COMPLETED
7. On failure: Increments attempt, applies backoff, sets available_at
8. After max retries: Moves to dead-letter queue

## Design Decisions

### Why Protocol Classes?
- Duck typing for flexibility
- Easy testing with mocks
- Clear contracts without inheritance
- Type checker validation

### Why Immutable Messages?
- Thread-safe by default
- Easier to reason about
- Functional programming friendly
- Prevents accidental mutations

### Why LISTEN/NOTIFY?
- Real-time delivery (no polling delay)
- Minimal database load
- PostgreSQL native feature
- Scales to thousands of messages/second

### Why Single Messages Table?
- Simplicity over premature optimization
- PostgreSQL handles millions of rows efficiently
- Partitioning can be added later if needed
- Easy to query and debug

## Usage Example

```python
from interfaces import Broker, Message
from config import DatabaseConfig, BrokerConfig

# Configuration
db_config = DatabaseConfig(
    host="localhost",
    port=5432,
    database="messaging",
    user="postgres",
    password="secret"
)
broker_config = BrokerConfig(database=db_config)

# Initialize broker
broker = create_broker(broker_config)
await broker.connect()

# Create queue
await broker.create_queue("email")

# Produce messages
producer = broker.producer()
message = await producer.send(
    queue="email",
    payload={"to": "user@example.com", "subject": "Hello"}
)

# Consume messages
async def handle_email(message: Message) -> None:
    email_data = message.payload
    # Send email...
    print(f"Sent email to {email_data['to']}")

consumer = broker.consumer()
await consumer.consume(
    queue="email",
    handler=handle_email,
    prefetch=5
)
```

## Future Considerations

- Message priority
- Scheduled/delayed messages
- Message filtering
- Metrics and observability
- Multi-queue transactions
- Partitioning for scale
- Compression for large payloads
