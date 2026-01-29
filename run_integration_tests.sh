#!/usr/bin/env bash

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "==========================================="
echo "PostgreSQL Messaging Integration Tests"
echo "==========================================="
echo ""

# Check if docker is running
if ! docker info > /dev/null 2>&1; then
    echo -e "${RED}✗ Docker is not running. Please start Docker first.${NC}"
    exit 1
fi

# Start PostgreSQL container
echo -e "${YELLOW}🐳 Starting PostgreSQL container...${NC}"
docker compose up -d postgres

# Wait for PostgreSQL to be healthy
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
echo ""

# Run integration tests
echo -e "${YELLOW}🧪 Running integration tests...${NC}"
if poetry run pytest tests/integration -v --tb=short; then
    echo ""
    echo -e "${GREEN}✓ All integration tests passed!${NC}"
    TEST_EXIT_CODE=0
else
    echo ""
    echo -e "${RED}✗ Some integration tests failed${NC}"
    TEST_EXIT_CODE=1
fi

# Stop PostgreSQL container
echo ""
echo -e "${YELLOW}🛑 Stopping PostgreSQL container...${NC}"
docker compose down

echo ""
if [ $TEST_EXIT_CODE -eq 0 ]; then
    echo -e "${GREEN}✓ Integration tests completed successfully${NC}"
else
    echo -e "${RED}✗ Integration tests failed${NC}"
fi

exit $TEST_EXIT_CODE
