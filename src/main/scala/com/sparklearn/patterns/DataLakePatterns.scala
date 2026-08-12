package com.sparklearn.patterns

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * Interview Pattern: Data Lake Patterns (Delta Lake Concepts)
 *
 * Covers: ACID transactions, time travel, merge (upsert),
 * schema enforcement, compaction, Z-ordering concepts.
 */
object DataLakePatterns {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 60)
    println("  PATTERN: DATA LAKE PATTERNS")
    println("=" * 60)

    import spark.implicits._

    // ===== UPSERT (MERGE) PATTERN =====
    println("\n--- 1. UPSERT / MERGE PATTERN ---")
    println("Update existing rows + Insert new rows in one operation")

    val existingTable = Seq(
      (1, "Alice", 90000, "2023-01-01"),
      (2, "Bob", 85000, "2023-01-01"),
      (3, "Charlie", 95000, "2023-01-01"),
      (4, "Diana", 88000, "2023-01-01")
    ).toDF("id", "name", "salary", "updated_at")

    val incomingData = Seq(
      (2, "Bob", 92000, "2023-06-01"),      // UPDATE: salary change
      (4, "Diana", 90000, "2023-06-01"),    // UPDATE: salary change
      (5, "Eve", 78000, "2023-06-01"),      // INSERT: new employee
      (6, "Frank", 82000, "2023-06-01")     // INSERT: new employee
    ).toDF("id", "name", "salary", "updated_at")

    // Without Delta Lake: manual merge implementation
    // Step 1: Find records to UPDATE (exist in both)
    val updates = existingTable.as("existing")
      .join(incomingData.as("incoming"), Seq("id"), "inner")
      .select(
        col("id"),
        col("incoming.name"),
        col("incoming.salary"),
        col("incoming.updated_at")
      )

    // Step 2: Find records to INSERT (only in incoming)
    val inserts = incomingData
      .join(existingTable, Seq("id"), "left_anti")

    // Step 3: Find unchanged records
    val unchanged = existingTable
      .join(incomingData, Seq("id"), "left_anti")

    // Step 4: Combine
    val merged = unchanged.union(updates).union(inserts).orderBy("id")

    println("Existing:")
    existingTable.show()
    println("Incoming:")
    incomingData.show()
    println("After MERGE (upsert):")
    merged.show()

    // ===== With Delta Lake (conceptual) =====
    println("""
    // With Delta Lake (production code):
    deltaTable.as("target")
      .merge(incomingDF.as("source"), "target.id = source.id")
      .whenMatched.updateAll()
      .whenNotMatched.insertAll()
      .execute()
    """)

    // ===== TIME TRAVEL CONCEPT =====
    println("\n--- 2. TIME TRAVEL (Versioning) ---")
    println("""
    Delta Lake / Iceberg provides time travel:

    // Read specific version
    spark.read.format("delta")
      .option("versionAsOf", 5)
      .load("path/to/table")

    // Read as of timestamp
    spark.read.format("delta")
      .option("timestampAsOf", "2023-01-01")
      .load("path/to/table")

    // View history
    DeltaTable.forPath("path").history().show()

    Use cases:
    - Audit: What did data look like last week?
    - Debugging: Compare current vs previous version
    - Recovery: Restore to known good state
    - Reproducibility: ML model trained on specific data version
    """)

    // Simulate versioning manually
    val version1 = existingTable.withColumn("_version", lit(1))
    val version2 = merged.withColumn("_version", lit(2))
    val versionedTable = version1.union(version2)

    println("Simulated version history:")
    versionedTable.groupBy("_version").count().show()

    // ===== SCHEMA ENFORCEMENT & EVOLUTION =====
    println("\n--- 3. SCHEMA ENFORCEMENT & EVOLUTION ---")
    println("""
    Schema Enforcement (schema on write):
    ┌──────────────────────────────────────────────────────┐
    │ Prevents writing data that doesn't match schema      │
    │                                                      │
    │ Table schema: (id INT, name STRING, salary DOUBLE)   │
    │ Write attempt: (id INT, name STRING, age INT)        │
    │ Result: AnalysisException! Schema mismatch.          │
    └──────────────────────────────────────────────────────┘

    Schema Evolution (allow schema changes):
    ┌──────────────────────────────────────────────────────┐
    │ df.write.format("delta")                             │
    │   .option("mergeSchema", "true")  // allow new cols  │
    │   .mode("append")                                    │
    │   .save("path")                                      │
    │                                                      │
    │ Or: ALTER TABLE ADD COLUMNS (new_col STRING)         │
    └──────────────────────────────────────────────────────┘
    """)

    // ===== COMPACTION (OPTIMIZE) =====
    println("\n--- 4. FILE COMPACTION ---")
    println("""
    Problem: Many small files from streaming/frequent writes

    Solution: Periodic compaction

    // Delta Lake:
    OPTIMIZE table_name
    OPTIMIZE table_name WHERE date = '2023-01-01'

    // Manual compaction:
    val df = spark.read.parquet("path/with/many/small/files")
    df.repartition(numOptimalFiles)
      .write.mode("overwrite")
      .parquet("path/compacted")

    Target: 256MB - 1GB per file (depends on use case)
    """)

    // ===== Z-ORDERING / DATA SKIPPING =====
    println("\n--- 5. Z-ORDERING (Multi-dimensional clustering) ---")
    println("""
    Z-ordering co-locates related data for faster queries:

    OPTIMIZE table_name ZORDER BY (column1, column2)

    ┌──────────────────────────────────────────────────────────┐
    │ Without Z-Order:                                         │
    │ File 1: city=[NY,SF,CH,AU] age=[20-50]  → scan all      │
    │ File 2: city=[NY,SF,CH,AU] age=[20-50]  → scan all      │
    │                                                          │
    │ With Z-Order on (city, age):                             │
    │ File 1: city=[NY,SF] age=[20-35]  → only scan if match  │
    │ File 2: city=[CH,AU] age=[36-50]  → skip if no match    │
    │                                                          │
    │ Query: WHERE city='NY' AND age=25                        │
    │ → Only reads File 1! (data skipping)                     │
    └──────────────────────────────────────────────────────────┘

    Best for:
    - Columns frequently used in WHERE clauses
    - High-cardinality columns
    - Multiple filter columns
    """)

    // ===== PARTITION STRATEGY =====
    println("\n--- 6. PARTITION STRATEGY ---")
    println("""
    ┌──────────────────────────────────────────────────────────────────┐
    │  Strategy              │ When to Use                              │
    ├────────────────────────┼──────────────────────────────────────────┤
    │  Partition by date     │ Time-series, daily incremental loads     │
    │  (year/month/day)      │ Most common pattern                     │
    ├────────────────────────┼──────────────────────────────────────────┤
    │  Partition by category │ Low cardinality (< 1000 distinct vals)  │
    │  (region, type)        │ Queries always filter on this column    │
    ├────────────────────────┼──────────────────────────────────────────┤
    │  No partitioning       │ Small tables (< 1GB)                    │
    │  + Z-Order             │ Queries on varied columns               │
    ├────────────────────────┼──────────────────────────────────────────┤
    │  Bucketing             │ Frequent joins on same column           │
    │                        │ Known query patterns                    │
    └──────────────────────────────────────────────────────────────────┘

    Anti-patterns:
    ✗ Partitioning on high-cardinality column (user_id → millions of dirs!)
    ✗ Partitions with < 1MB data each
    ✗ Too many partition levels (year/month/day/hour/minute)
    """)

    // ===== CDC (Change Data Capture) =====
    println("\n--- 7. CDC (Change Data Capture) PATTERN ---")

    val cdcEvents = Seq(
      (1, "insert", "Alice", 90000, "2023-01-01 10:00:00"),
      (2, "insert", "Bob", 85000, "2023-01-01 10:00:00"),
      (1, "update", "Alice", 95000, "2023-01-15 14:00:00"),
      (3, "insert", "Charlie", 92000, "2023-01-20 09:00:00"),
      (2, "delete", "Bob", 85000, "2023-02-01 11:00:00"),
      (1, "update", "Alice", 100000, "2023-02-10 16:00:00")
    ).toDF("id", "operation", "name", "salary", "event_time")
      .withColumn("event_time", to_timestamp(col("event_time")))

    println("CDC Events stream:")
    cdcEvents.show()

    // Apply CDC to get current state
    val latestWindow = Window.partitionBy("id").orderBy(col("event_time").desc)

    val currentState = cdcEvents
      .withColumn("rn", row_number().over(latestWindow))
      .filter(col("rn") === 1)
      .filter(col("operation") =!= "delete")
      .select("id", "name", "salary")
      .orderBy("id")

    println("Current state after applying CDC:")
    currentState.show()

    println("\n✓ Data Lake Patterns complete!")
  }
}

