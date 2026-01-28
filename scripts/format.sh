#!/bin/bash
# Auto-formatter script - automatically fixes code style issues

set -e

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "======================================="
echo "Auto-formatting Code"
echo "======================================="
echo ""

# Ruff formatter
echo -e "${YELLOW}✨ Formatting code with Ruff...${NC}"
poetry run ruff format .
echo -e "${GREEN}✓ Code formatted${NC}"
echo ""

# Ruff auto-fix
echo -e "${YELLOW}🔧 Auto-fixing linting issues...${NC}"
poetry run ruff check --fix .
echo -e "${GREEN}✓ Linting issues fixed${NC}"
echo ""

echo -e "${GREEN}✓ Done! Code has been formatted and auto-fixed.${NC}"
echo -e "Run './scripts/lint.sh' to check for remaining issues."
