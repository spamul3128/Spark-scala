#!/bin/bash
# =============================================================
# Client Script - Interactive menu for Spark operations
# =============================================================

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m'

show_menu() {
    clear
    echo -e "${BLUE}╔══════════════════════════════════════════════════╗${NC}"
    echo -e "${BLUE}║       Spark Scala Learning - Client Menu         ║${NC}"
    echo -e "${BLUE}╠══════════════════════════════════════════════════╣${NC}"
    echo -e "${BLUE}║                                                  ║${NC}"
    echo -e "${BLUE}║  ${YELLOW}CLUSTER MANAGEMENT${BLUE}                             ║${NC}"
    echo -e "${BLUE}║   1) Start Spark Cluster                         ║${NC}"
    echo -e "${BLUE}║   2) Stop Spark Cluster                          ║${NC}"
    echo -e "${BLUE}║   3) Cluster Status                              ║${NC}"
    echo -e "${BLUE}║   4) View Logs                                   ║${NC}"
    echo -e "${BLUE}║                                                  ║${NC}"
    echo -e "${BLUE}║  ${YELLOW}BUILD & DEPLOY${BLUE}                                 ║${NC}"
    echo -e "${BLUE}║   5) Build Application (sbt assembly)            ║${NC}"
    echo -e "${BLUE}║   6) Build & Submit All Examples                  ║${NC}"
    echo -e "${BLUE}║                                                  ║${NC}"
    echo -e "${BLUE}║  ${YELLOW}RUN INDIVIDUAL EXAMPLES${BLUE}                        ║${NC}"
    echo -e "${BLUE}║   7) RDD Basics                                  ║${NC}"
    echo -e "${BLUE}║   8) DataFrame Operations                        ║${NC}"
    echo -e "${BLUE}║   9) Spark SQL                                   ║${NC}"
    echo -e "${BLUE}║  10) Aggregations                                ║${NC}"
    echo -e "${BLUE}║  11) Joins                                       ║${NC}"
    echo -e "${BLUE}║  12) Window Functions                            ║${NC}"
    echo -e "${BLUE}║  13) ETL Pipeline                                ║${NC}"
    echo -e "${BLUE}║  14) ML Pipeline                                 ║${NC}"
    echo -e "${BLUE}║                                                  ║${NC}"
    echo -e "${BLUE}║  ${YELLOW}INTERACTIVE SHELLS${BLUE}                             ║${NC}"
    echo -e "${BLUE}║  15) Spark Scala Shell                           ║${NC}"
    echo -e "${BLUE}║  16) Spark SQL Shell                             ║${NC}"
    echo -e "${BLUE}║                                                  ║${NC}"
    echo -e "${BLUE}║   0) Exit                                        ║${NC}"
    echo -e "${BLUE}║                                                  ║${NC}"
    echo -e "${BLUE}╚══════════════════════════════════════════════════╝${NC}"
    echo ""
    echo -n "  Select option: "
}

while true; do
    show_menu
    read -r choice
    echo ""

    case $choice in
        1)  "$SCRIPT_DIR/spark-cluster.sh" start ;;
        2)  "$SCRIPT_DIR/spark-cluster.sh" stop ;;
        3)  "$SCRIPT_DIR/spark-cluster.sh" status ;;
        4)  "$SCRIPT_DIR/spark-cluster.sh" logs ;;
        5)  "$SCRIPT_DIR/spark-cluster.sh" build ;;
        6)  "$SCRIPT_DIR/spark-cluster.sh" build && "$SCRIPT_DIR/run-all-examples.sh" ;;
        7)  "$SCRIPT_DIR/spark-cluster.sh" submit basics ;;
        8)  "$SCRIPT_DIR/spark-cluster.sh" submit dataframe ;;
        9)  "$SCRIPT_DIR/spark-cluster.sh" submit sql ;;
        10) "$SCRIPT_DIR/spark-cluster.sh" submit aggregation ;;
        11) "$SCRIPT_DIR/spark-cluster.sh" submit join ;;
        12) "$SCRIPT_DIR/spark-cluster.sh" submit window ;;
        13) "$SCRIPT_DIR/spark-cluster.sh" submit etl ;;
        14) "$SCRIPT_DIR/spark-cluster.sh" submit ml ;;
        15) "$SCRIPT_DIR/spark-cluster.sh" shell ;;
        16) "$SCRIPT_DIR/spark-cluster.sh" sql ;;
        0)  echo -e "${GREEN}Goodbye!${NC}"; exit 0 ;;
        *)  echo -e "${YELLOW}Invalid option${NC}" ;;
    esac

    echo ""
    echo -n "Press Enter to continue..."
    read -r
done

