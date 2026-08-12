#!/bin/bash
# =============================================================
# Batch Job Runner - Runs all examples sequentially
# =============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

GREEN='\033[0;32m'
BLUE='\033[0;34m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${BLUE}============================================${NC}"
echo -e "${BLUE}  Running All Spark Examples (Batch Mode)${NC}"
echo -e "${BLUE}============================================${NC}"

EXAMPLES=("basics" "dataframe" "sql" "aggregation" "join" "window" "etl" "ml")

for example in "${EXAMPLES[@]}"; do
    echo ""
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${BLUE}  Running: $example${NC}"
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

    if "$SCRIPT_DIR/spark-cluster.sh" submit "$example"; then
        echo -e "${GREEN}  ✓ $example completed successfully${NC}"
    else
        echo -e "${RED}  ✗ $example failed${NC}"
    fi
done

echo ""
echo -e "${GREEN}============================================${NC}"
echo -e "${GREEN}  All batch jobs completed!${NC}"
echo -e "${GREEN}============================================${NC}"

