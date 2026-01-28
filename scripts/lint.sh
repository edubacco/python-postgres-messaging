#!/bin/bash
# Lint checker script - checks code quality without making changes

set -e

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

echo "======================================="
echo "Code Quality Checks"
echo "======================================="
echo ""

EXIT_CODE=0

# Ruff linter
echo -e "${YELLOW}🔍 Running Ruff linter...${NC}"
if poetry run ruff check .; then
    echo -e "${GREEN}✓ Ruff linting passed${NC}"
else
    echo -e "${RED}✗ Ruff linting failed${NC}"
    EXIT_CODE=1
fi
echo ""

# Ruff formatter check
echo -e "${YELLOW}✨ Checking code formatting...${NC}"
if poetry run ruff format --check .; then
    echo -e "${GREEN}✓ Code formatting is correct${NC}"
else
    echo -e "${RED}✗ Code formatting needs changes${NC}"
    EXIT_CODE=1
fi
echo ""

# mypy type checker
echo -e "${YELLOW}🔍 Running mypy type checker...${NC}"
if poetry run mypy postgres_messaging; then
    echo -e "${GREEN}✓ Type checking passed${NC}"
else
    echo -e "${RED}✗ Type checking failed${NC}"
    EXIT_CODE=1
fi
echo ""

if [ $EXIT_CODE -eq 0 ]; then
    echo -e "${GREEN}✓ All checks passed!${NC}"
else
    echo -e "${RED}✗ Some checks failed. Run './scripts/format.sh' to auto-fix formatting issues.${NC}"
fi

exit $EXIT_CODE
