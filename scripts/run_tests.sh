#!/usr/bin/env bash

set -e

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Function to show usage
usage() {
    echo "Usage: $0 {unit|integration|coverage|all} [--no-docker]"
    echo ""
    echo "Commands:"
    echo "  all          - Run all tests (default)"
    echo "  unit         - Run unit tests only"
    echo "  integration  - Run integration tests"
    echo "  coverage     - Run unit tests with coverage report"
    echo ""
    echo "Options:"
    echo "  --no-docker  - Skip starting PostgreSQL container (assumes DB is already running)"
    echo "  -h, --help   - Show this help message"
    exit 1
}

# Default values
MODE="all"
USE_DOCKER=true

# Parse arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        unit|integration|coverage|all)
            MODE="$1"
            shift
            ;;
        --docker)
            USE_DOCKER=true
            shift
            ;;
        --no-docker)
            USE_DOCKER=false
            shift
            ;;
        -h|--help)
            usage
            ;;
        *)
            echo -e "${RED}Unknown option: $1${NC}"
            usage
            ;;
    esac
done

# Check if poetry is installed
if ! command -v poetry &> /dev/null; then
    echo -e "${RED}Error: poetry is not installed. Please install it first.${NC}"
    exit 1
fi

# Check if dependencies are installed
if ! poetry run python -c "import pytest" &> /dev/null; then
    echo -e "${RED}Error: Dependencies not installed. Please run 'poetry install' first.${NC}"
    exit 1
fi

# Docker management functions
start_docker() {
    if ! docker info > /dev/null 2>&1; then
        echo -e "${RED}✗ Docker is not running. Please start Docker first.${NC}"
        exit 1
    fi

    echo -e "${YELLOW}🐳 Starting PostgreSQL container...${NC}"
    docker compose up -d postgres

    echo -e "${YELLOW}⏳ Waiting for PostgreSQL to be ready...${NC}"
    MAX_RETRIES=30
    RETRY_COUNT=0
    until docker compose exec postgres pg_isready -U testuser -d testdb > /dev/null 2>&1; do
        RETRY_COUNT=$((RETRY_COUNT + 1))
        if [ $RETRY_COUNT -ge $MAX_RETRIES ]; then
            echo -e "${RED}✗ PostgreSQL failed to start after $MAX_RETRIES seconds${NC}"
            docker compose logs postgres
            docker compose down
            exit 1
        fi
        sleep 1
    done
    
    # Extra wait to ensure port is mapped and accessible from host
    sleep 2
    echo -e "${GREEN}✓ PostgreSQL is ready${NC}"
}

stop_docker() {
    echo ""
    echo -e "${YELLOW}🛑 Stopping PostgreSQL container...${NC}"
    docker compose down
}

# Main execution
echo "==========================================="
echo "PostgreSQL Messaging Library Tests: $MODE"
echo "==========================================="
echo ""

# Handle Docker for integration/all tests
if [[ "$USE_DOCKER" == true ]]; then
    if [[ "$MODE" == "unit" || "$MODE" == "coverage" ]]; then
        : # Docker not needed for unit/coverage tests
    else
        start_docker
        trap stop_docker EXIT
    fi
fi

EXIT_CODE=0

case "$MODE" in
    "unit")
        echo -e "${YELLOW}Running unit tests...${NC}"
        poetry run pytest tests/ --ignore=tests/integration
        EXIT_CODE=$?
        ;;
    "integration")
        echo -e "${YELLOW}Running integration tests...${NC}"
        poetry run pytest tests/integration
        EXIT_CODE=$?
        ;;
    "coverage")
        echo -e "${YELLOW}Running tests with coverage...${NC}"
        poetry run pytest tests/ --ignore=tests/integration --cov=postgres_messaging --cov-report=term-missing --cov-report=html
        EXIT_CODE=$?
        if [ $EXIT_CODE -eq 0 ]; then
            echo ""
            echo -e "${GREEN}✓ Coverage report generated in htmlcov/index.html${NC}"
        fi
        ;;
    "all")
        echo -e "${YELLOW}Running all tests (unit + integration)...${NC}"
        poetry run pytest tests/
        EXIT_CODE=$?
        ;;
esac

echo ""
if [ $EXIT_CODE -eq 0 ]; then
    echo -e "${GREEN}✓ All tests passed!${NC}"
else
    echo -e "${RED}✗ Some tests failed${NC}"
fi

exit $EXIT_CODE
