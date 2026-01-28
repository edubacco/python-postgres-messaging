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

# Check if pytest is installed
if ! command -v pytest &> /dev/null; then
    echo -e "${RED}Error: pytest is not installed${NC}"
    echo "Install with: pip install pytest pytest-asyncio"
    exit 1
fi

# Run tests based on arguments
case "${1:-all}" in
    "unit")
        echo -e "${YELLOW}Running unit tests...${NC}"
        pytest tests/ -v -m "not integration"
        ;;
    "integration")
        echo -e "${YELLOW}Running integration tests...${NC}"
        pytest tests/ -v -m "integration"
        ;;
    "coverage")
        echo -e "${YELLOW}Running tests with coverage...${NC}"
        pytest tests/ --cov=. --cov-report=term-missing --cov-report=html
        echo ""
        echo -e "${GREEN}Coverage report generated in htmlcov/index.html${NC}"
        ;;
    "fast")
        echo -e "${YELLOW}Running fast unit tests only...${NC}"
        pytest tests/ -v -m "not slow and not integration"
        ;;
    "watch")
        echo -e "${YELLOW}Running tests in watch mode...${NC}"
        if command -v pytest-watch &> /dev/null; then
            pytest-watch tests/
        else
            echo -e "${RED}pytest-watch not installed${NC}"
            echo "Install with: pip install pytest-watch"
            exit 1
        fi
        ;;
    "all"|*)
        echo -e "${YELLOW}Running all tests...${NC}"
        pytest tests/ -v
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
