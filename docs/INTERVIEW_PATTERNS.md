# Spark Interview Patterns & Design Patterns

This module contains **10 interview-focused patterns** commonly asked in Spark/Data Engineering interviews.

## 📋 Pattern Index

| # | Pattern | File | Key Topics |
|---|---------|------|------------|
| 1 | Data Skew Handling | `DataSkewHandling.scala` | Salting, broadcast, isolate hot keys, AQE |
| 2 | Performance Optimization | `PerformanceOptimization.scala` | Partitioning, caching, broadcast vars, explain plans |
| 3 | Deduplication | `DeduplicationPatterns.scala` | dropDuplicates, window dedup, priority dedup, incremental |
| 4 | Slowly Changing Dimensions | `SlowlyChangingDimensions.scala` | SCD Type 1, 2, 3, point-in-time queries |
| 5 | Advanced Analytics | `AdvancedAnalytics.scala` | Sessionization, funnels, gap detection, YoY |
| 6 | Schema Evolution | `SchemaEvolution.scala` | Schema alignment, null handling, data validation |
| 7 | Interview Questions | `InterviewQuestions.scala` | Top coding questions with solutions |
| 8 | Streaming Patterns | `StreamingPatterns.scala` | Lambda/Kappa, watermarks, exactly-once |
| 9 | Memory & Tuning | `MemoryAndTuning.scala` | Memory model, OOM fixes, shuffle tuning |
| 10 | Data Lake Patterns | `DataLakePatterns.scala` | MERGE/upsert, CDC, compaction, Z-ordering |

## 🎯 Running Patterns

```bash
# Run all interview patterns
./scripts/spark-cluster.sh submit patterns

# Run individual pattern
./scripts/spark-cluster.sh submit skew
./scripts/spark-cluster.sh submit performance
./scripts/spark-cluster.sh submit dedup
./scripts/spark-cluster.sh submit scd
./scripts/spark-cluster.sh submit analytics
./scripts/spark-cluster.sh submit schema
./scripts/spark-cluster.sh submit interview
./scripts/spark-cluster.sh submit streaming-patterns
./scripts/spark-cluster.sh submit memory
./scripts/spark-cluster.sh submit datalake
```

---

## 🔥 Top Interview Questions Covered

### Conceptual Questions (Explained in Code Comments)

1. **What is the difference between `map` and `flatMap`?**
   → See `RDDBasics.scala`

2. **Explain narrow vs wide transformations**
   → Narrow: map, filter (no shuffle). Wide: groupBy, join (shuffle required)

3. **What causes data skew and how to fix it?**
   → See `DataSkewHandling.scala` (salting, broadcast, AQE)

4. **Difference between `repartition` and `coalesce`?**
   → See `PerformanceOptimization.scala` (shuffle vs no-shuffle)

5. **Explain Spark's memory model**
   → See `MemoryAndTuning.scala` (storage/execution memory)

6. **What is a shuffle and when does it happen?**
   → See `MemoryAndTuning.scala` (groupBy, join, repartition, sort)

7. **How does Spark handle late data in streaming?**
   → See `StreamingPatterns.scala` (watermarking)

8. **Explain SCD Type 2 implementation**
   → See `SlowlyChangingDimensions.scala` (full working example)

9. **How to handle exactly-once semantics?**
   → See `StreamingPatterns.scala` (idempotent writes, checkpointing)

10. **What is predicate pushdown?**
    → See `PerformanceOptimization.scala` (filter pushed to Parquet reader)

### Coding Questions (Full Solutions)

| Question | Location |
|----------|----------|
| Find second highest salary per department | `InterviewQuestions.scala` Q1 |
| Employees earning above dept average | `InterviewQuestions.scala` Q2 |
| Max consecutive login days | `InterviewQuestions.scala` Q3 |
| Pivot table implementation | `InterviewQuestions.scala` Q4 |
| Consecutive month purchases | `InterviewQuestions.scala` Q5 |
| Moving averages (3-day, 7-day) | `InterviewQuestions.scala` Q6 |
| Outlier detection (IQR method) | `InterviewQuestions.scala` Q7 |
| Word frequency with stop words | `InterviewQuestions.scala` Q8 |
| Running balance calculation | `InterviewQuestions.scala` Q9 |
| Find mutual friends (graph) | `InterviewQuestions.scala` Q10 |
| Sessionization from clickstream | `AdvancedAnalytics.scala` |
| Funnel analysis & conversion | `AdvancedAnalytics.scala` |
| Gap and island detection | `AdvancedAnalytics.scala` |
| Year-over-year comparison | `AdvancedAnalytics.scala` |
| Dedup keeping latest record | `DeduplicationPatterns.scala` |
| Priority-based dedup | `DeduplicationPatterns.scala` |
| MERGE/UPSERT implementation | `DataLakePatterns.scala` |
| CDC (Change Data Capture) | `DataLakePatterns.scala` |

---

## 💡 Key Concepts Cheat Sheet

### Spark Execution Model
```
Driver → SparkContext → DAG Scheduler → Task Scheduler → Executors
                                ↓
                    Job → Stages → Tasks
                    (action)  (shuffle boundary)  (per partition)
```

### Transformation Types
```
NARROW (no shuffle):          WIDE (shuffle required):
  - map                         - groupByKey / reduceByKey
  - filter                      - join (non-broadcast)
  - flatMap                     - repartition
  - mapPartitions               - distinct
  - union                       - sort / orderBy
  - coalesce                    - intersection
```

### Join Strategies
```
┌─────────────────────────────────────────────────────────────┐
│ Strategy          │ When                                     │
├───────────────────┼──────────────────────────────────────────┤
│ Broadcast Hash    │ One side < broadcast threshold (10MB)    │
│ Sort Merge        │ Both sides large, equi-join              │
│ Shuffle Hash      │ One side fits in memory after partition  │
│ Cartesian         │ Non-equi join (AVOID if possible!)       │
└─────────────────────────────────────────────────────────────┘
```

### Caching Decision Matrix
```
Cache when:
  ✓ DataFrame used multiple times
  ✓ After expensive transformations
  ✓ Before iterative algorithms (ML)

Don't cache when:
  ✗ Used only once
  ✗ Data too large for memory
  ✗ Source is already fast (small Parquet)
```

### Partition Guidelines
```
Too few partitions:
  - Under-utilization of cluster
  - OOM on individual tasks
  - Slow processing

Too many partitions:
  - Scheduling overhead
  - Small file problem
  - Excessive network I/O

Sweet spot: 128MB-256MB per partition
Rule: 2-4 partitions per available core
```

