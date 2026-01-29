#!/bin/bash
# Test runner script for the messaging library

set -e  # Exit on error

echo "==================================="
echo "PostgreSQL Messaging Library Tests"
echo "==================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Check if poetry is installed
if ! command -v poetry &> /dev/null; then
    echo -e "${RED}Error: poetry is not installed${NC}"
    echo "Install with: asdf install"
    exit 1
fi

# Check if dependencies are installed
if ! poetry run python -c "import pytest" &> /dev/null; then
    echo -e "${RED}Error: Dependencies not installed${NC}"
    echo "Install with: poetry install"
    exit 1
fi

# Run tests based on arguments
case "${1:-unit}" in
    "unit")
        echo -e "${YELLOW}Running unit tests...${NC}"
        poetry run pytest tests/ --ignore=tests/integration -v
        ;;
    "integration")
        echo -e "${YELLOW}Running integration tests...${NC}"
        echo -e "${YELLOW}Note: Use ./run_integration_tests.sh to run with Docker${NC}"
        poetry run pytest tests/integration -v
        ;;
    "coverage")
        echo -e "${YELLOW}Running tests with coverage...${NC}"
        poetry run pytest tests/ --ignore=tests/integration --cov=postgres_messaging --cov-report=term-missing --cov-report=html
        echo ""
        echo -e "${GREEN}Coverage report generated in htmlcov/index.html${NC}"
        ;;
    "all")
        echo -e "${YELLOW}Running all tests (unit + integration)...${NC}"
        echo -e "${YELLOW}Note: Integration tests require PostgreSQL on port 5434${NC}"
        poetry run pytest tests/ -v
        ;;
    *)
        echo "Usage: $0 {unit|integration|coverage|all}"
        echo ""
        echo "  unit         - Run unit tests only (default)"
        echo "  integration  - Run integration tests (requires PostgreSQL)"
        echo "  coverage     - Run unit tests with coverage report"
        echo "  all          - Run all tests"
        echo ""
        echo "For integration tests with Docker:"
        echo "  ./run_integration_tests.sh"
        exit 1
        ;;
esac

exit_code=$?

if [ $exit_code -eq 0 ]; then
    echo ""
    echo -e "${GREEN}✓ All tests passed!${NC}"
else
    echo ""
    echo -e "${RED}✗ Some tests failed${NC}"
fi

exit $exit_code
