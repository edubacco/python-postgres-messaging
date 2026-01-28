# Test Suite

Comprehensive test suite for the PostgreSQL messaging library.

## Overview

The test suite uses `pytest` and `pytest-asyncio` for async testing. Tests are organized by component with full coverage of functionality.

## Test Structure

```
tests/
├── __init__.py           # Test package
├── conftest.py           # Pytest fixtures and configuration
├── test_config.py        # Configuration tests
├── test_serialization.py # Serialization tests
├── test_producer.py      # Producer tests
├── test_consumer.py      # Consumer tests
├── test_queue.py         # Queue tests
└── test_broker.py        # Broker tests
```

## Running Tests

### Run All Tests

```bash
pytest
```

Or use the test runner script:

```bash
./run_tests.sh
```

### Run Specific Test Files

```bash
pytest tests/test_producer.py
pytest tests/test_consumer.py -v
```

### Run Specific Test Classes or Methods

```bash
# Run specific class
pytest tests/test_producer.py::TestPostgresProducer

# Run specific test
pytest tests/test_producer.py::TestPostgresProducer::test_send_message_success
```

### Run Tests with Coverage

```bash
pytest --cov=. --cov-report=html
```

Or:

```bash
./run_tests.sh coverage
```

Open `htmlcov/index.html` to view the coverage report.

### Run Tests in Watch Mode

```bash
./run_tests.sh watch
```

Requires `pytest-watch`:

```bash
pip install pytest-watch
```

## Test Categories

### Unit Tests

Fast tests that use mocking and don't require a database:

```bash
pytest -m "not integration"
```

### Integration Tests

Tests that require a running PostgreSQL database:

```bash
pytest -m integration
```

Note: Integration tests are currently not included but can be added.

## Writing Tests

### Basic Test Structure

```python
import pytest
from unittest.mock import AsyncMock

class TestMyComponent:
    """Tests for MyComponent."""

    @pytest.mark.asyncio
    async def test_async_method(self, mock_pool):
        """Test description."""
        # Arrange
        mock_pool.fetchval = AsyncMock(return_value=42)

        # Act
        result = await my_async_function(mock_pool)

        # Assert
        assert result == 42
```

### Using Fixtures

Fixtures are defined in `conftest.py`:

```python
def test_with_config(broker_config):
    """Use broker_config fixture."""
    assert broker_config.database.host == "localhost"

@pytest.mark.asyncio
async def test_with_mock_pool(mock_pool):
    """Use mock_pool fixture."""
    mock_pool.fetchval = AsyncMock(return_value=1)
    result = await mock_pool.fetchval("SELECT 1")
    assert result == 1
```

### Testing Async Code

Use `@pytest.mark.asyncio` decorator:

```python
@pytest.mark.asyncio
async def test_async_function():
    """Test async function."""
    result = await some_async_function()
    assert result is not None
```

### Mocking AsyncPG

```python
from unittest.mock import AsyncMock

mock_pool = AsyncMock()
mock_pool.fetchrow = AsyncMock(return_value={'id': 1, 'data': 'test'})
```

## Test Coverage

Current test coverage by component:

- **Serialization**: 100% - All functions tested
- **Config**: 100% - All dataclasses tested
- **Producer**: ~95% - Core functionality covered
- **Consumer**: ~90% - Core functionality and decorators tested
- **Queue**: ~95% - All operations tested
- **Broker**: ~90% - Lifecycle and factories tested

## Continuous Integration

To run tests in CI/CD:

```yaml
# Example GitHub Actions workflow
name: Tests

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest

    services:
      postgres:
        image: postgres:16
        env:
          POSTGRES_PASSWORD: secret
          POSTGRES_DB: messaging_test
        options: >-
          --health-cmd pg_isready
          --health-interval 10s
          --health-timeout 5s
          --health-retries 5
        ports:
          - 5432:5432

    steps:
      - uses: actions/checkout@v3
      - uses: actions/setup-python@v4
        with:
          python-version: '3.11'
      - run: pip install -r requirements.txt
      - run: pytest --cov=. --cov-report=xml
      - uses: codecov/codecov-action@v3
```

## Best Practices

1. **Test Naming**: Use descriptive names that explain what is being tested
2. **Arrange-Act-Assert**: Structure tests clearly
3. **One Assert Per Test**: Focus tests on single behaviors
4. **Use Fixtures**: Share setup code via fixtures
5. **Mock External Dependencies**: Use mocks for database and I/O
6. **Test Edge Cases**: Include error conditions and boundary cases
7. **Keep Tests Fast**: Unit tests should run in milliseconds

## Debugging Tests

### Run with Verbose Output

```bash
pytest -vv
```

### Show Print Statements

```bash
pytest -s
```

### Stop on First Failure

```bash
pytest -x
```

### Run Last Failed Tests

```bash
pytest --lf
```

### Debug with PDB

```bash
pytest --pdb
```

## Adding New Tests

When adding new functionality:

1. Write tests first (TDD approach recommended)
2. Add tests to appropriate test file
3. Use existing fixtures when possible
4. Run tests to verify they fail initially
5. Implement functionality
6. Verify tests pass
7. Check coverage: `pytest --cov`

## Troubleshooting

### Tests Failing

```bash
# Run with verbose output
pytest -vv

# Show captured output
pytest -s

# Run single test to isolate issue
pytest tests/test_file.py::test_specific_test -vv
```

### Import Errors

Make sure you're running from the project root:

```bash
cd /path/to/python-postgres-messaging
pytest
```

### Async Warnings

If you see warnings about async, ensure `pytest-asyncio` is installed:

```bash
pip install pytest-asyncio
```

## Resources

- [Pytest Documentation](https://docs.pytest.org/)
- [pytest-asyncio Documentation](https://pytest-asyncio.readthedocs.io/)
- [Python unittest.mock Documentation](https://docs.python.org/3/library/unittest.mock.html)
