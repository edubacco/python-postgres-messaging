# Setup Guide

This guide will help you set up and run the PostgreSQL messaging library.

## Prerequisites

- Python 3.14 or higher (managed via asdf)
- PostgreSQL 14 or higher
- Poetry for dependency management

## Installation

### 1. Install Python and Poetry via asdf

```bash
# Install asdf if not already installed
# See: https://asdf-vm.com/guide/getting-started.html

# Install Python and Poetry plugins
asdf plugin add python
asdf plugin add poetry

# Install versions specified in .tool-versions
asdf install
```

### 2. Install Dependencies

```bash
# Install dependencies and create virtualenv
poetry install

# Activate the virtualenv
poetry shell
```

Or run commands without activating the shell:

```bash
poetry run python example_complete.py
```

### 2. Setup PostgreSQL

Start PostgreSQL if not already running:

```bash
# macOS (Homebrew)
brew services start postgresql@16

# Linux (systemd)
sudo systemctl start postgresql

# Docker
docker run -d \
  --name postgres-messaging \
  -e POSTGRES_PASSWORD=secret \
  -e POSTGRES_DB=messaging \
  -p 5432:5432 \
  postgres:16
```

### 3. Create Database

```bash
# Connect to PostgreSQL
psql -U postgres

# Create database
CREATE DATABASE messaging;

# Exit
\q
```

### 4. Initialize Schema

The library will automatically initialize the schema when you call `broker.initialize_schema()`, but you can also do it manually:

```bash
psql -U postgres -d messaging -f schema.sql
```

## Running Examples

### Basic Example

```bash
python example_complete.py
```

### Run Specific Examples

Edit `example_complete.py` to run specific examples:

```python
if __name__ == "__main__":
    # Run only the example you want
    asyncio.run(example_with_broker())
```

## Configuration

### Environment Variables

You can set connection details via environment variables:

```bash
export PGHOST=localhost
export PGPORT=5432
export PGDATABASE=messaging
export PGUSER=postgres
export PGPASSWORD=secret
```

### Code Configuration

```python
from config import DatabaseConfig, BrokerConfig

config = BrokerConfig(
    database=DatabaseConfig(
        host="localhost",
        port=5432,
        database="messaging",
        user="postgres",
        password="secret",
        pool_size=10
    )
)
```

### URL Configuration

```python
from broker import create_broker_from_url

broker = await create_broker_from_url(
    "postgresql://postgres:secret@localhost:5432/messaging"
)
```

## Testing the Setup

### Quick Test

```python
import asyncio
from broker import create_broker_from_url

async def test():
    broker = await create_broker_from_url(
        "postgresql://postgres:secret@localhost:5432/messaging"
    )
    await broker.initialize_schema()

    health = await broker.health_check()
    print(f"Connected: {health}")

    await broker.disconnect()

asyncio.run(test())
```

Run it:

```bash
python test_connection.py
```

## Troubleshooting

### Connection Issues

**Problem**: `Cannot connect to PostgreSQL`

**Solutions**:
- Check PostgreSQL is running: `pg_isready`
- Verify connection details
- Check firewall settings
- Ensure PostgreSQL accepts connections from your host

### Permission Issues

**Problem**: `permission denied for table messages`

**Solution**: Grant necessary permissions:

```sql
GRANT ALL PRIVILEGES ON DATABASE messaging TO postgres;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO postgres;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO postgres;
```

### Schema Issues

**Problem**: `relation "messages" does not exist`

**Solution**: Initialize the schema:

```python
await broker.initialize_schema()
```

Or manually:

```bash
psql -U postgres -d messaging -f schema.sql
```

## Development Setup

### Install Dev Dependencies

Dev dependencies are automatically installed with `poetry install`. They're in the `[tool.poetry.group.dev.dependencies]` section.

### Run Type Checking

```bash
poetry run mypy postgres_messaging
```

### Run Tests

```bash
poetry run pytest
```

Or use the test script:

```bash
./run_tests.sh
```

### Format and Lint Code

```bash
# Auto-format and auto-fix issues
./scripts/format.sh

# Or manually:
poetry run ruff format .
poetry run ruff check --fix .

# Check without fixing
./scripts/lint.sh

# Or manually:
poetry run ruff check .
poetry run mypy postgres_messaging
```

### Add New Dependencies

```bash
# Add a runtime dependency
poetry add package-name

# Add a dev dependency
poetry add --group dev package-name

# Update dependencies
poetry update
```

## Next Steps

- Read [ARCHITECTURE.md](ARCHITECTURE.md) to understand the design
- Check [examples.py](examples.py) for more usage patterns
- Read the [README.md](README.md) for API documentation
- Start building your application!

## Production Considerations

### Connection Pooling

Adjust pool size based on your workload:

```python
DatabaseConfig(
    pool_size=20,  # Increase for high concurrency
    pool_timeout=30
)
```

### Queue Configuration

Configure retry behavior:

```python
QueueConfig(
    max_retries=5,  # More retries for critical messages
    visibility_timeout=60,  # Longer timeout for slow handlers
    dead_letter_queue="dlq"  # Collect failed messages
)
```

### Monitoring

- Monitor queue sizes: `queue.stats()`
- Check broker health: `broker.health_check()`
- Watch PostgreSQL logs for errors
- Track message processing times

### Security

- Use strong passwords
- Enable SSL for PostgreSQL connections
- Restrict database permissions
- Don't commit secrets to version control
- Use environment variables or secret managers

### Performance

- Add indexes for your query patterns
- Partition tables for high volume
- Use batch operations when possible
- Monitor and optimize handler performance
- Consider message payload sizes
