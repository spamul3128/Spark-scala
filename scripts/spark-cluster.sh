#!/bin/bash
# =============================================================
# Spark Cluster Management Scripts
# =============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Colors
GREEN='\033[0;32m'
BLUE='\033[0;34m'
RED='\033[0;31m'
NC='\033[0m'

print_header() {
    echo -e "${BLUE}============================================${NC}"
    echo -e "${BLUE}  $1${NC}"
    echo -e "${BLUE}============================================${NC}"
}

case "$1" in
    start)
        print_header "Starting Spark Cluster"
        cd "$PROJECT_DIR"
        mkdir -p spark-events
        docker compose up -d
        echo -e "${GREEN}✓ Spark cluster started!${NC}"
        echo "  Master UI: http://localhost:8080"
        echo "  Worker 1:  http://localhost:8081"
        echo "  Worker 2:  http://localhost:8082"
        echo "  Spark App: http://localhost:4040 (when job running)"
        ;;
    stop)
        print_header "Stopping Spark Cluster"
        cd "$PROJECT_DIR"
        docker compose down
        echo -e "${GREEN}✓ Spark cluster stopped${NC}"
        ;;
    status)
        print_header "Spark Cluster Status"
        docker compose ps
        ;;
    logs)
        SERVICE=${2:-spark-master}
        print_header "Logs: $SERVICE"
        docker compose logs -f "$SERVICE"
        ;;
    build)
        print_header "Building Spark Application"
        cd "$PROJECT_DIR"
        sbt clean assembly
        echo -e "${GREEN}✓ Application built successfully${NC}"
        echo "  JAR: target/scala-2.12/Spark-scala-assembly-1.0.0.jar"
        ;;
    submit)
        EXAMPLE=${2:-all}
        DATA_PATH=${3:-/opt/spark-data}
        print_header "Submitting Job: $EXAMPLE"
        docker exec spark-master /opt/bitnami/spark/bin/spark-submit \
            --master spark://spark-master:7077 \
            --deploy-mode client \
            --driver-memory 1g \
            --executor-memory 1g \
            --executor-cores 1 \
            --class com.sparklearn.Main \
            /opt/spark-apps/Spark-scala-assembly-1.0.0.jar \
            "$EXAMPLE" "$DATA_PATH"
        echo -e "${GREEN}✓ Job completed${NC}"
        ;;
    shell)
        print_header "Opening Spark Shell"
        docker exec -it spark-master /opt/bitnami/spark/bin/spark-shell \
            --master spark://spark-master:7077
        ;;
    pyspark)
        print_header "Opening PySpark Shell"
        docker exec -it spark-master /opt/bitnami/spark/bin/pyspark \
            --master spark://spark-master:7077
        ;;
    sql)
        print_header "Opening Spark SQL Shell"
        docker exec -it spark-master /opt/bitnami/spark/bin/spark-sql \
            --master spark://spark-master:7077
        ;;
    clean)
        print_header "Cleaning output data"
        rm -rf "$PROJECT_DIR/data/output"
        rm -rf "$PROJECT_DIR/spark-events"
        echo -e "${GREEN}✓ Cleaned${NC}"
        ;;
    *)
        echo "Usage: $0 {start|stop|status|logs|build|submit|shell|pyspark|sql|clean}"
        echo ""
        echo "Commands:"
        echo "  start           - Start Spark cluster (docker compose up)"
        echo "  stop            - Stop Spark cluster (docker compose down)"
        echo "  status          - Show cluster status"
        echo "  logs [service]  - Show logs (default: spark-master)"
        echo "  build           - Build the Spark application JAR"
        echo "  submit [example]- Submit a job"
        echo "                    Basics: basics|dataframe|sql|aggregation|join|window|etl|ml|all"
        echo "                    Patterns: skew|performance|dedup|scd|analytics|schema|interview|streaming-patterns|memory|datalake|patterns"
        echo "  shell           - Open Spark Scala shell"
        echo "  pyspark         - Open PySpark shell"
        echo "  sql             - Open Spark SQL shell"
        echo "  clean           - Remove output data"
        exit 1
        ;;
esac

