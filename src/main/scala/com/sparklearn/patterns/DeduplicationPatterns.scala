package com.sparklearn.patterns

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types._

/**
 * Interview Pattern: Deduplication Strategies
 *
 * Common interview question: "How do you handle duplicates in Spark?"
 * Covers multiple approaches with different use cases.
 */
object DeduplicationPatterns {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 60)
    println("  PATTERN: DEDUPLICATION STRATEGIES")
    println("=" * 60)

    import spark.implicits._

    // Create sample data with duplicates
    val rawData = Seq(
      (1, "Alice", "2023-01-01 10:00:00", 100.0, "completed"),
      (1, "Alice", "2023-01-01 10:00:00", 100.0, "completed"),  // Exact duplicate
      (2, "Bob", "2023-01-01 11:00:00", 200.0, "pending"),
      (2, "Bob", "2023-01-01 11:30:00", 200.0, "completed"),    // Same id, updated status
      (3, "Charlie", "2023-01-01 12:00:00", 300.0, "completed"),
      (3, "Charlie", "2023-01-01 12:00:00", 350.0, "completed"), // Same id+time, diff amount
      (4, "Diana", "2023-01-01 13:00:00", 400.0, "completed"),
      (4, "Diana", "2023-01-02 09:00:00", 450.0, "completed"),  // Same id, next day
      (5, "Eve", "2023-01-01 14:00:00", 500.0, "pending"),
      (5, "Eve", "2023-01-01 14:00:00", 500.0, "completed")     // Same record, status update
    ).toDF("id", "name", "timestamp", "amount", "status")

    println("\n--- Raw data with duplicates ---")
    rawData.show()
    println(s"Total rows: ${rawData.count()}")

    // STRATEGY 1: dropDuplicates() - remove exact duplicates
    println("\n--- Strategy 1: dropDuplicates() - Exact duplicates only ---")
    val exactDedup = rawData.dropDuplicates()
    exactDedup.show()
    println(s"After exact dedup: ${exactDedup.count()} rows")

    // STRATEGY 2: dropDuplicates on subset of columns
    println("\n--- Strategy 2: dropDuplicates on key columns ---")
    val keyDedup = rawData.dropDuplicates(Seq("id", "timestamp"))
    keyDedup.show()
    println(s"After key dedup: ${keyDedup.count()} rows")

    // STRATEGY 3: Keep latest record per key (most common interview question!)
    println("\n--- Strategy 3: Keep LATEST record per ID (Window + row_number) ---")
    val windowSpec = Window.partitionBy("id").orderBy(col("timestamp").desc)

    val latestPerKey = rawData
      .withColumn("row_num", row_number().over(windowSpec))
      .filter(col("row_num") === 1)
      .drop("row_num")

    latestPerKey.show()
    println(s"After keeping latest: ${latestPerKey.count()} rows")

    // STRATEGY 4: Keep record with specific priority
    println("\n--- Strategy 4: Priority-based dedup (completed > pending) ---")
    val statusPriority = when(col("status") === "completed", 1)
      .when(col("status") === "pending", 2)
      .otherwise(3)

    val priorityWindow = Window.partitionBy("id")
      .orderBy(statusPriority.asc, col("timestamp").desc)

    val priorityDedup = rawData
      .withColumn("priority_rank", row_number().over(priorityWindow))
      .filter(col("priority_rank") === 1)
      .drop("priority_rank")

    priorityDedup.show()
    println(s"After priority dedup: ${priorityDedup.count()} rows")

    // STRATEGY 5: Merge duplicates (aggregate)
    println("\n--- Strategy 5: MERGE duplicates (aggregate values) ---")
    val mergedDedup = rawData
      .groupBy("id", "name")
      .agg(
        max("timestamp").as("latest_timestamp"),
        sum("amount").as("total_amount"),
        last("status").as("final_status"),
        count("*").as("duplicate_count")
      )
    mergedDedup.show()

    // STRATEGY 6: Incremental dedup (SCD Type 1 - overwrite)
    println("\n--- Strategy 6: Incremental Dedup (existing + new data) ---")

    val existingData = Seq(
      (1, "Alice", "2023-01-01", 100.0),
      (2, "Bob", "2023-01-01", 200.0),
      (3, "Charlie", "2023-01-01", 300.0)
    ).toDF("id", "name", "date", "amount")

    val newData = Seq(
      (2, "Bob", "2023-01-02", 250.0),     // Updated
      (4, "Diana", "2023-01-02", 400.0),   // New record
      (3, "Charlie", "2023-01-02", 350.0)  // Updated
    ).toDF("id", "name", "date", "amount")

    // Union and keep latest
    val merged = existingData.union(newData)
    val dedupWindow = Window.partitionBy("id").orderBy(col("date").desc)

    val finalResult = merged
      .withColumn("rn", row_number().over(dedupWindow))
      .filter(col("rn") === 1)
      .drop("rn")

    println("Existing:")
    existingData.show()
    println("New:")
    newData.show()
    println("After incremental merge:")
    finalResult.show()

    println("\n✓ Deduplication Patterns complete!")
  }
}

