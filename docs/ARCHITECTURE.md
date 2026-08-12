# Architecture Documentation

## System Architecture Diagram

```
╔═══════════════════════════════════════════════════════════════════════════════╗
║                       SPARK SCALA LEARNING PLATFORM                          ║
╠═══════════════════════════════════════════════════════════════════════════════╣
║                                                                               ║
║  ┌─────────────────────────────────────────────────────────────────────────┐ ║
║  │                         PRESENTATION LAYER                               │ ║
║  ├─────────────────────────────────────────────────────────────────────────┤ ║
║  │                                                                         │ ║
║  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌───────────┐  │ ║
║  │  │Interactive   │  │  Batch Job   │  │  Spark Shell │  │  Web UI   │  │ ║
║  │  │Client Menu   │  │  Runner      │  │  (REPL)      │  │  (:8080)  │  │ ║
║  │  │(client.sh)   │  │(run-all.sh)  │  │              │  │           │  │ ║
║  │  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘  └─────┬─────┘  │ ║
║  │         │                  │                  │                │        │ ║
║  └─────────┼──────────────────┼──────────────────┼────────────────┼────────┘ ║
║            │                  │                  │                │          ║
║  ┌─────────▼──────────────────▼──────────────────▼────────────────▼────────┐ ║
║  │                       ORCHESTRATION LAYER                                │ ║
║  ├─────────────────────────────────────────────────────────────────────────┤ ║
║  │                                                                         │ ║
║  │  ┌─────────────────────────────────────────────────────────────────┐   │ ║
║  │  │              spark-cluster.sh (Management Script)                │   │ ║
║  │  │                                                                 │   │ ║
║  │  │  Commands: start | stop | status | build | submit | shell       │   │ ║
║  │  └─────────────────────────────┬───────────────────────────────────┘   │ ║
║  │                                │                                        │ ║
║  │  ┌─────────────────────────────▼───────────────────────────────────┐   │ ║
║  │  │              Docker Compose Orchestrator                         │   │ ║
║  │  └─────────────────────────────┬───────────────────────────────────┘   │ ║
║  │                                │                                        │ ║
║  └────────────────────────────────┼────────────────────────────────────────┘ ║
║                                   │                                          ║
║  ┌────────────────────────────────▼────────────────────────────────────────┐ ║
║  │                       COMPUTE LAYER (Docker Network)                     │ ║
║  ├─────────────────────────────────────────────────────────────────────────┤ ║
║  │                                                                         │ ║
║  │  ┌───────────────────────────────────────────────────────────────────┐ │ ║
║  │  │                    SPARK MASTER NODE                               │ │ ║
║  │  │                                                                   │ │ ║
║  │  │  ┌──────────────┐  ┌──────────────┐  ┌────────────────────────┐ │ │ ║
║  │  │  │  Cluster     │  │   DAG        │  │    Task Scheduler      │ │ │ ║
║  │  │  │  Manager     │  │   Scheduler  │  │                        │ │ │ ║
║  │  │  └──────────────┘  └──────────────┘  └────────────────────────┘ │ │ ║
║  │  │                                                                   │ │ ║
║  │  │  ┌──────────────┐  ┌──────────────┐  ┌────────────────────────┐ │ │ ║
║  │  │  │  Driver      │  │   SparkSQL   │  │    Catalyst            │ │ │ ║
║  │  │  │  Program     │  │   Engine     │  │    Optimizer           │ │ │ ║
║  │  │  └──────────────┘  └──────────────┘  └────────────────────────┘ │ │ ║
║  │  │                                                                   │ │ ║
║  │  │  Ports: 7077 (RPC) | 8080 (Web UI) | 4040 (App UI)              │ │ ║
║  │  └────────────────────────────────┬──────────────────────────────────┘ │ ║
║  │                                   │                                     │ ║
║  │              ┌────────────────────┼────────────────────┐                │ ║
║  │              │                    │                    │                │ ║
║  │  ┌───────────▼─────────┐  ┌──────▼──────────────┐                     │ ║
║  │  │   SPARK WORKER 1    │  │   SPARK WORKER 2    │                     │ ║
║  │  │                     │  │                     │                     │ ║
║  │  │  ┌───────────────┐  │  │  ┌───────────────┐  │                     │ ║
║  │  │  │  Executor 1   │  │  │  │  Executor 1   │  │                     │ ║
║  │  │  │  ┌────┬────┐  │  │  │  │  ┌────┬────┐  │  │                     │ ║
║  │  │  │  │Task│Task│  │  │  │  │  │Task│Task│  │  │                     │ ║
║  │  │  │  └────┴────┘  │  │  │  │  └────┴────┘  │  │                     │ ║
║  │  │  └───────────────┘  │  │  └───────────────┘  │                     │ ║
║  │  │                     │  │                     │                     │ ║
║  │  │  Memory: 2GB        │  │  Memory: 2GB        │                     │ ║
║  │  │  Cores: 2           │  │  Cores: 2           │                     │ ║
║  │  │  Port: 8081         │  │  Port: 8082         │                     │ ║
║  │  └─────────────────────┘  └─────────────────────┘                     │ ║
║  │                                                                         │ ║
║  └─────────────────────────────────────────────────────────────────────────┘ ║
║                                                                               ║
║  ┌─────────────────────────────────────────────────────────────────────────┐ ║
║  │                        APPLICATION LAYER                                 │ ║
║  ├─────────────────────────────────────────────────────────────────────────┤ ║
║  │                                                                         │ ║
║  │  Main.scala ──▶ Routes to example modules based on CLI args             │ ║
║  │                                                                         │ ║
║  │  ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────┐          │ ║
║  │  │ RDDBasics  │ │DataFrameOps│ │  SparkSQL  │ │Aggregation │          │ ║
║  │  │            │ │            │ │  Examples  │ │  Examples  │          │ ║
║  │  │• parallelize│ │• read CSV │ │• temp views│ │• groupBy   │          │ ║
║  │  │• map/filter│ │• schema   │ │• SELECT    │ │• pivot     │          │ ║
║  │  │• reduce    │ │• withCol  │ │• JOIN      │ │• rollup    │          │ ║
║  │  │• cache     │ │• write    │ │• CTE       │ │• UDF       │          │ ║
║  │  └────────────┘ └────────────┘ └────────────┘ └────────────┘          │ ║
║  │                                                                         │ ║
║  │  ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────┐          │ ║
║  │  │   Joins    │ │  Window    │ │    ETL     │ │     ML     │          │ ║
║  │  │  Examples  │ │ Functions  │ │  Pipeline  │ │  Pipeline  │          │ ║
║  │  │            │ │            │ │            │ │            │          │ ║
║  │  │• inner     │ │• row_num  │ │• extract   │ │• features  │          │ ║
║  │  │• left/right│ │• lag/lead │ │• transform │ │• LinearReg │          │ ║
║  │  │• anti/semi │ │• running  │ │• load      │ │• LogReg    │          │ ║
║  │  │• cross     │ │• ntile    │ │• quality   │ │• evaluate  │          │ ║
║  │  └────────────┘ └────────────┘ └────────────┘ └────────────┘          │ ║
║  │                                                                         │ ║
║  └─────────────────────────────────────────────────────────────────────────┘ ║
║                                                                               ║
║  ┌─────────────────────────────────────────────────────────────────────────┐ ║
║  │                          DATA LAYER                                      │ ║
║  ├─────────────────────────────────────────────────────────────────────────┤ ║
║  │                                                                         │ ║
║  │  INPUT (Shared Volume: ./data → /opt/spark-data)                        │ ║
║  │  ┌──────────────┐ ┌────────────────┐ ┌──────────┐ ┌──────────────┐    │ ║
║  │  │employees.csv │ │transactions.csv│ │products  │ │web_logs.json │    │ ║
║  │  │ 25 employees │ │ 30 transactions│ │.csv (10) │ │ 20 events    │    │ ║
║  │  │              │ │                │ │          │ │              │    │ ║
║  │  │ Fields:      │ │ Fields:        │ │ Fields:  │ │ Fields:      │    │ ║
║  │  │ • id         │ │ • txn_id       │ │ • id     │ │ • timestamp  │    │ ║
║  │  │ • name       │ │ • customer_id  │ │ • name   │ │ • user_id    │    │ ║
║  │  │ • age        │ │ • product_id   │ │ • category│ │ • page       │    │ ║
║  │  │ • department │ │ • amount       │ │ • price  │ │ • duration   │    │ ║
║  │  │ • salary     │ │ • quantity     │ │ • stock  │ │ • device     │    │ ║
║  │  │ • city       │ │ • date         │ │ • supplier│ │ • browser    │    │ ║
║  │  │ • join_date  │ │ • payment      │ │          │ │              │    │ ║
║  │  │              │ │ • status       │ │          │ │              │    │ ║
║  │  └──────────────┘ └────────────────┘ └──────────┘ └──────────────┘    │ ║
║  │                                                                         │ ║
║  │  OUTPUT (./data/output/)                                                │ ║
║  │  ┌──────────────────┐ ┌────────────────────┐ ┌─────────────────────┐  │ ║
║  │  │ enriched_        │ │ customer_summary/  │ │ daily_summary/     │  │ ║
║  │  │ transactions/    │ │ (Parquet)          │ │ (CSV)              │  │ ║
║  │  │ (Parquet,        │ │                    │ │                    │  │ ║
║  │  │  partitioned by  │ │ • total_orders     │ │ • date             │  │ ║
║  │  │  year/month)     │ │ • total_spent      │ │ • category         │  │ ║
║  │  │                  │ │ • avg_order_value  │ │ • revenue          │  │ ║
║  │  │                  │ │ • segment          │ │ • items_sold       │  │ ║
║  │  └──────────────────┘ └────────────────────┘ └─────────────────────┘  │ ║
║  │                                                                         │ ║
║  └─────────────────────────────────────────────────────────────────────────┘ ║
║                                                                               ║
╚═══════════════════════════════════════════════════════════════════════════════╝
```

## Data Flow Diagram

```
                    ┌─────────────────────────────────────────┐
                    │              DATA FLOW                    │
                    └─────────────────────────────────────────┘

  INPUT FILES                    PROCESSING                      OUTPUT
  ──────────                    ──────────                      ──────

  employees.csv ──┐
                  │         ┌──────────────────┐
  transactions   ─┤────────▶│  Spark Engine    │
  .csv            │         │                  │
                  │         │  1. Read/Parse   │        ┌──────────────┐
  products.csv ───┤         │  2. Clean/Valid  │───────▶│  Parquet     │
                  │         │  3. Transform    │        │  (enriched)  │
  web_logs.json ──┘         │  4. Aggregate   │        └──────────────┘
                            │  5. ML/Predict  │
                            │  6. Write       │        ┌──────────────┐
                            │                  │───────▶│  CSV         │
                            └──────────────────┘        │  (reports)   │
                                                        └──────────────┘
                                    │
                                    │
                                    ▼
                            ┌──────────────────┐
                            │   Console Output  │
                            │   (Learning)      │
                            └──────────────────┘
```

## Spark Job Execution Flow

```
┌──────────────────────────────────────────────────────────────────────┐
│                    SPARK JOB EXECUTION FLOW                           │
└──────────────────────────────────────────────────────────────────────┘

  spark-submit                SparkContext              Workers
  ──────────                  ────────────              ───────
       │
       │  1. Submit JAR
       ▼
  ┌─────────┐
  │ Driver  │──── 2. Connect to Master ────▶ ┌──────────────┐
  │ Program │                                │ Spark Master │
  └────┬────┘                                └──────┬───────┘
       │                                            │
       │  3. Request Resources                      │ 4. Allocate
       │                                            │    Executors
       │                                            ▼
       │                                    ┌───────────────┐
       │◀─── 5. Executors Register ─────────│   Executors   │
       │                                    │  (on Workers) │
       │                                    └───────┬───────┘
       │                                            │
       │  6. Send Tasks (Stages)                    │
       ├────────────────────────────────────────────▶
       │                                            │
       │                                            │ 7. Execute
       │                                            │    Tasks
       │                                            │
       │◀────── 8. Return Results ──────────────────┤
       │                                            │
       │  9. Combine Results                        │
       │                                            │
       ▼                                            │
  ┌─────────┐                                      │
  │ Output  │  10. Release Resources               │
  │ Results │──────────────────────────────────────▶│
  └─────────┘                                      │
```

## Technology Stack

| Component | Technology | Version |
|-----------|-----------|---------|
| Language | Scala | 2.12.17 |
| Framework | Apache Spark | 3.3.2 |
| Build Tool | SBT | 1.9.x |
| Container | Docker + Compose | Latest |
| Base Image | bitnami/spark | 3.3.2 |
| Testing | ScalaTest | 3.2.15 |
| Packaging | sbt-assembly | 2.1.1 |

## Key Design Decisions

1. **Bitnami Spark Image**: Production-ready, well-maintained, consistent configuration
2. **Shared Volumes**: Data and JARs accessible to all nodes without HDFS
3. **2 Workers**: Demonstrates parallelism without excessive resource usage
4. **Modular Examples**: Each lesson is independent, can run separately
5. **Fat JAR (assembly)**: Single deployable artifact with all dependencies
6. **Parquet Output**: Columnar format for efficient analytics queries

