# Spark Scala Learning Project

A comprehensive Apache Spark learning project with Scala, Docker-based cluster, and practical examples covering RDD, DataFrame, SQL, ML, and ETL pipelines.

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        SPARK SCALA LEARNING PROJECT                       │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  ┌──────────────┐     ┌──────────────────────────────────────────────┐  │
│  │   Client     │     │          Docker Compose Network               │  │
│  │   (CLI/Menu) │     │                                              │  │
│  │              │────▶│  ┌────────────────────────────────────────┐  │  │
│  │  • build     │     │  │          SPARK MASTER (:8080)          │  │  │
│  │  • submit    │     │  │                                        │  │  │
│  │  • shell     │     │  │  • Cluster Manager                     │  │  │
│  │  • monitor   │     │  │  • Resource Allocation                 │  │  │
│  └──────────────┘     │  │  • Job Scheduling                      │  │  │
│                       │  │  • Web UI: http://localhost:8080        │  │  │
│                       │  └──────────────┬─────────────────────────┘  │  │
│                       │                 │                             │  │
│                       │        ┌────────┴────────┐                   │  │
│                       │        │                 │                    │  │
│                       │  ┌─────▼──────┐   ┌─────▼──────┐            │  │
│                       │  │  WORKER 1  │   │  WORKER 2  │            │  │
│                       │  │  (:8081)   │   │  (:8082)   │            │  │
│                       │  │            │   │            │            │  │
│                       │  │  2 Cores   │   │  2 Cores   │            │  │
│                       │  │  2GB RAM   │   │  2GB RAM   │            │  │
│                       │  └─────┬──────┘   └─────┬──────┘            │  │
│                       │        │                 │                    │  │
│                       │        └────────┬────────┘                   │  │
│                       │                 │                             │  │
│                       │        ┌────────▼────────┐                   │  │
│                       │        │  SHARED VOLUMES │                   │  │
│                       │        │                 │                    │  │
│                       │        │  /opt/spark-data│ ◀── data/         │  │
│                       │        │  /opt/spark-apps│ ◀── target/       │  │
│                       │        └─────────────────┘                   │  │
│                       └──────────────────────────────────────────────┘  │
│                                                                          │
├─────────────────────────────────────────────────────────────────────────┤
│                         APPLICATION LAYERS                                │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  ┌─────────┐  ┌──────────┐  ┌─────────┐  ┌──────┐  ┌──────────────┐  │
│  │   RDD   │  │DataFrame │  │  Spark  │  │  ML  │  │     ETL      │  │
│  │ Basics  │  │   Ops    │  │   SQL   │  │Pipe  │  │   Pipeline   │  │
│  │         │  │          │  │         │  │      │  │              │  │
│  │• map    │  │• select  │  │• SELECT │  │• LR  │  │• Extract     │  │
│  │• filter │  │• filter  │  │• JOIN   │  │• RF  │  │• Transform   │  │
│  │• reduce │  │• join    │  │• CTE    │  │• Pipe│  │• Load        │  │
│  │• group  │  │• window  │  │• Window │  │• Eval│  │• Quality     │  │
│  └─────────┘  └──────────┘  └─────────┘  └──────┘  └──────────────┘  │
│                                                                          │
├─────────────────────────────────────────────────────────────────────────┤
│                           DATA LAYER                                     │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  ┌──────────────┐  ┌────────────────┐  ┌──────────┐  ┌─────────────┐  │
│  │employees.csv │  │transactions.csv│  │products  │  │web_logs.json│  │
│  │  25 records  │  │   30 records   │  │.csv 10   │  │  20 records │  │
│  └──────────────┘  └────────────────┘  └──────────┘  └─────────────┘  │
│                                                                          │
│  OUTPUT: Parquet (partitioned) │ CSV (reports) │ Parquet (summaries)     │
└─────────────────────────────────────────────────────────────────────────┘
```

## 📁 Project Structure

```
Spark-scala/
├── build.sbt                    # SBT build configuration
├── docker-compose.yml           # Spark cluster definition
├── project/
│   ├── build.properties         # SBT version
│   └── plugins.sbt              # SBT plugins (assembly)
├── data/                        # Sample datasets
│   ├── employees.csv            # Employee data (25 records)
│   ├── transactions.csv         # Transaction data (30 records)
│   ├── products.csv             # Product catalog (10 records)
│   └── web_logs.json            # Web analytics (20 records)
├── scripts/
│   ├── spark-cluster.sh         # Cluster management commands
│   ├── run-all-examples.sh      # Batch runner for all examples
│   └── client.sh               # Interactive client menu
├── src/
│   ├── main/scala/com/sparklearn/
│   │   ├── Main.scala           # Entry point & router
│   │   ├── RDDBasics.scala      # Lesson 1: RDD operations
│   │   ├── DataFrameOps.scala   # Lesson 2: DataFrame API
│   │   ├── SparkSQLExamples.scala # Lesson 3: SQL queries
│   │   ├── AggregationExamples.scala # Lesson 4: Aggregations
│   │   ├── JoinExamples.scala   # Lesson 5: Join types
│   │   ├── WindowFunctions.scala # Lesson 6: Window functions
│   │   ├── ETLPipeline.scala    # Lesson 7: ETL pipeline
│   │   └── MLPipelineExample.scala # Lesson 8: ML pipelines
│   └── test/scala/
└── docs/
    └── ARCHITECTURE.md          # Detailed architecture docs
```

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- SBT (Scala Build Tool)
- Java 8+ / JDK 11

### 1. Start the Cluster

```bash
# Make scripts executable
chmod +x scripts/*.sh

# Start Spark cluster
./scripts/spark-cluster.sh start
```

### 2. Build the Application

```bash
./scripts/spark-cluster.sh build
```

### 3. Run Examples

```bash
# Run all examples
./scripts/spark-cluster.sh submit all

# Run specific example
./scripts/spark-cluster.sh submit basics
./scripts/spark-cluster.sh submit dataframe
./scripts/spark-cluster.sh submit sql
./scripts/spark-cluster.sh submit aggregation
./scripts/spark-cluster.sh submit join
./scripts/spark-cluster.sh submit window
./scripts/spark-cluster.sh submit etl
./scripts/spark-cluster.sh submit ml
```

### 4. Interactive Client

```bash
./scripts/client.sh
```

### 5. Open Spark Shell

```bash
./scripts/spark-cluster.sh shell
```

## 📚 Lessons Overview

### Lesson 1: RDD Basics (`RDDBasics.scala`)
- Creating RDDs from collections
- **Transformations**: `map`, `filter`, `flatMap`, `reduceByKey`, `groupByKey`
- **Actions**: `collect`, `count`, `reduce`, `take`
- Set operations: `union`, `intersection`, `subtract`
- Caching and persistence

### Lesson 2: DataFrame Operations (`DataFrameOps.scala`)
- Reading CSV/JSON with schema inference
- Explicit schema definition with `StructType`
- `select`, `filter`, `withColumn`, `orderBy`
- Type casting and column expressions
- `when`/`otherwise` conditional logic
- Writing data in Parquet format

### Lesson 3: Spark SQL (`SparkSQLExamples.scala`)
- Creating temporary views
- `SELECT`, `WHERE`, `GROUP BY`, `HAVING`
- Subqueries and Common Table Expressions (CTEs)
- `CASE WHEN` expressions
- Date functions
- Mixing DataFrame API with SQL

### Lesson 4: Aggregation Patterns (`AggregationExamples.scala`)
- Multiple aggregations with `agg()`
- Pivot tables
- `ROLLUP` and `CUBE` for subtotals
- `collect_list` / `collect_set`
- User Defined Functions (UDFs)
- Conditional aggregation

### Lesson 5: Join Operations (`JoinExamples.scala`)
- Inner, Left, Right, Full Outer joins
- Cross join (Cartesian product)
- Left Anti join (find non-matching)
- Left Semi join (existence check)
- Multi-table joins
- Join optimization tips

### Lesson 6: Window Functions (`WindowFunctions.scala`)
- `ROW_NUMBER`, `RANK`, `DENSE_RANK`
- `LAG` / `LEAD` for time-series
- Running totals (cumulative sum)
- Moving averages
- `NTILE` for percentiles/quartiles
- `PERCENT_RANK`

### Lesson 7: ETL Pipeline (`ETLPipeline.scala`)
- **Extract**: Multi-source loading (CSV, JSON)
- **Transform**: Cleaning, validation, enrichment
- **Load**: Partitioned Parquet output
- Data quality reports
- Customer segmentation
- Revenue analytics

### Lesson 8: ML Pipeline (`MLPipelineExample.scala`)
- Feature engineering (`StringIndexer`, `VectorAssembler`)
- Linear Regression for salary prediction
- Logistic Regression for classification
- Pipeline API for reproducible workflows
- Model evaluation (RMSE, R², AUC-ROC)

## 🐳 Docker Commands Reference

```bash
# Start cluster
docker compose up -d

# Stop cluster
docker compose down

# View master logs
docker compose logs -f spark-master

# Scale workers
docker compose up -d --scale spark-worker-1=3

# Access master container
docker exec -it spark-master bash

# Submit job manually
docker exec spark-master /opt/bitnami/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --class com.sparklearn.Main \
  /opt/spark-apps/Spark-scala-assembly-1.0.0.jar \
  all /opt/spark-data
```

## 🌐 Web UIs

| Service | URL | Description |
|---------|-----|-------------|
| Spark Master | http://localhost:8080 | Cluster overview, workers, apps |
| Worker 1 | http://localhost:8081 | Worker 1 details |
| Worker 2 | http://localhost:8082 | Worker 2 details |
| Spark App UI | http://localhost:4040 | Active job details (when running) |
| History Server | http://localhost:18080 | Completed job history |

## 🔧 Development Workflow

```bash
# 1. Edit Scala code in src/main/scala/com/sparklearn/

# 2. Build fat JAR
sbt assembly

# 3. Submit to cluster
./scripts/spark-cluster.sh submit <example>

# 4. Check results in Spark UI
open http://localhost:8080
```

## 📊 Sample Data Description

### employees.csv
| Column | Type | Description |
|--------|------|-------------|
| id | Int | Employee ID |
| name | String | Full name |
| age | Int | Age |
| department | String | Engineering/Marketing/Sales |
| salary | Double | Annual salary |
| city | String | Office location |
| join_date | Date | Employment start date |

### transactions.csv
| Column | Type | Description |
|--------|------|-------------|
| transaction_id | String | Unique transaction ID |
| customer_id | String | Customer reference |
| product_id | String | Product reference |
| amount | Double | Transaction amount |
| quantity | Int | Items purchased |
| transaction_date | Date | Date of transaction |
| payment_method | String | credit_card/debit_card/paypal |
| status | String | completed/pending/cancelled |

### products.csv
| Column | Type | Description |
|--------|------|-------------|
| product_id | String | Product ID |
| product_name | String | Product name |
| category | String | Electronics/Furniture/Accessories |
| price | Double | Unit price |
| stock_quantity | Int | Available stock |
| supplier | String | Supplier name |

## 🎓 Learning Path

1. **Start here** → `RDDBasics.scala` - Understand distributed computing fundamentals
2. **Level up** → `DataFrameOps.scala` - Learn the modern Spark API
3. **Query data** → `SparkSQLExamples.scala` - Use familiar SQL syntax
4. **Analyze** → `AggregationExamples.scala` - Master data summarization
5. **Combine** → `JoinExamples.scala` - Work with related datasets
6. **Advanced** → `WindowFunctions.scala` - Analytics and ranking
7. **Real-world** → `ETLPipeline.scala` - Build production pipelines
8. **ML** → `MLPipelineExample.scala` - Predictive analytics

## License

MIT - For educational purposes.

