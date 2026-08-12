package com.sparklearn.patterns

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel

/**
 * Interview Pattern: Performance Optimization Techniques
 *
 * Covers: Partitioning, Bucketing, Caching, Broadcast variables,
 * Accumulators, Coalesce vs Repartition, Predicate Pushdown
 */
object PerformanceOptimization {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 60)
    println("  PATTERN: PERFORMANCE OPTIMIZATION")
    println("=" * 60)

    import spark.implicits._

    val employeesDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/employees.csv")

    // === PARTITION OPTIMIZATION ===
    println("\n--- 1. REPARTITION vs COALESCE ---")
    println("""
    | Operation   | Shuffle | Use Case                          |
    |-------------|---------|-----------------------------------|
    | repartition | YES     | Increase partitions, even dist.   |
    | coalesce    | NO      | Decrease partitions (narrow dep.) |
    """.stripMargin)

    val df = spark.range(1000000)
    println(s"Default partitions: ${df.rdd.getNumPartitions}")

    // Repartition - causes full shuffle
    val repartitioned = df.repartition(8)
    println(s"After repartition(8): ${repartitioned.rdd.getNumPartitions}")

    // Coalesce - no shuffle, just combines partitions
    val coalesced = repartitioned.coalesce(2)
    println(s"After coalesce(2): ${coalesced.rdd.getNumPartitions}")

    // Repartition by column (for join optimization)
    val repartByDept = employeesDF.repartition(col("department"))
    println(s"Repartition by department: ${repartByDept.rdd.getNumPartitions} partitions")

    // === CACHING STRATEGIES ===
    println("\n--- 2. CACHING STRATEGIES ---")
    println("""
    | Storage Level          | Memory | Disk | Serialized | Replicated |
    |------------------------|--------|------|------------|------------|
    | MEMORY_ONLY           | ✓      |      |            |            |
    | MEMORY_AND_DISK       | ✓      | ✓    |            |            |
    | MEMORY_ONLY_SER       | ✓      |      | ✓          |            |
    | MEMORY_AND_DISK_SER   | ✓      | ✓    | ✓          |            |
    | DISK_ONLY             |        | ✓    |            |            |
    | MEMORY_ONLY_2         | ✓      |      |            | ✓          |
    """.stripMargin)

    // cache() = persist(MEMORY_AND_DISK)
    val cachedDF = employeesDF
      .filter(col("salary") > 80000)
      .cache()

    // Force materialization
    cachedDF.count()
    println("DataFrame cached in memory")

    // When to use MEMORY_ONLY_SER (less memory, more CPU)
    val serializedCache = employeesDF
      .persist(StorageLevel.MEMORY_ONLY_SER)
    serializedCache.count()
    println("Serialized cache stored")

    // Always unpersist when done
    cachedDF.unpersist()
    serializedCache.unpersist()

    // === BROADCAST VARIABLES ===
    println("\n--- 3. BROADCAST VARIABLES ---")
    println("Use for small lookup data shared across all executors")

    val sc = spark.sparkContext
    val countryLookup = Map(
      "US" -> "United States",
      "UK" -> "United Kingdom",
      "DE" -> "Germany",
      "JP" -> "Japan"
    )
    val broadcastLookup = sc.broadcast(countryLookup)

    val countryCodes = Seq("US", "UK", "DE", "JP", "US", "UK").toDF("code")
    val resolved = countryCodes.map { row =>
      val code = row.getString(0)
      (code, broadcastLookup.value.getOrElse(code, "Unknown"))
    }.toDF("code", "country_name")
    resolved.show()

    broadcastLookup.destroy()

    // === ACCUMULATORS ===
    println("\n--- 4. ACCUMULATORS ---")
    println("Track metrics across distributed execution")

    val invalidRecords = sc.longAccumulator("invalid_records")
    val processedRecords = sc.longAccumulator("processed_records")

    val numbers = sc.parallelize(1 to 100)
    numbers.foreach { n =>
      if (n % 7 == 0) invalidRecords.add(1)
      else processedRecords.add(1)
    }
    println(s"Processed: ${processedRecords.value}, Invalid: ${invalidRecords.value}")

    // === PREDICATE PUSHDOWN ===
    println("\n--- 5. PREDICATE PUSHDOWN ---")
    println("""
    Optimization where filters are pushed down to the data source.
    Works with: Parquet, ORC, JDBC

    Example: Reading Parquet with filter
    spark.read.parquet("data.parquet")
      .filter(col("date") === "2023-01-01")

    The filter is pushed to Parquet reader - only reads relevant row groups.

    Enable: spark.sql.parquet.filterPushdown = true (default)
    """)

    // === PARTITION PRUNING ===
    println("\n--- 6. PARTITION PRUNING ---")
    println("""
    When data is partitioned on disk by a column:
      data/year=2023/month=01/
      data/year=2023/month=02/

    Querying with: .filter(col("year") === 2023 && col("month") === 1)
    Only reads the matching partition directory.
    """)

    // Write partitioned data
    employeesDF.write
      .mode("overwrite")
      .partitionBy("department")
      .parquet(s"$dataPath/output/partitioned_employees")

    // Reading with filter - only scans relevant partition
    val engOnly = spark.read
      .parquet(s"$dataPath/output/partitioned_employees")
      .filter(col("department") === "Engineering")
    println(s"Partition pruning result: ${engOnly.count()} Engineering employees")

    // === BUCKETING ===
    println("\n--- 7. BUCKETING ---")
    println("""
    Pre-shuffle data at write time for faster joins later.
    Data with same bucket key goes to same file.

    Useful when:
    - Frequently joining on same column
    - Table is read many times
    """)

    employeesDF.write
      .mode("overwrite")
      .bucketBy(4, "department")
      .sortBy("salary")
      .saveAsTable("bucketed_employees")

    println("Bucketed table created (4 buckets on 'department', sorted by 'salary')")

    // Clean up
    spark.sql("DROP TABLE IF EXISTS bucketed_employees")

    // === EXPLAIN PLAN ===
    println("\n--- 8. READING EXPLAIN PLANS ---")
    val joinedDF = employeesDF.as("e1")
      .join(employeesDF.as("e2"), col("e1.department") === col("e2.department"))
      .filter(col("e1.salary") > 100000)

    println("Physical Plan:")
    joinedDF.explain(true)

    println("\n✓ Performance Optimization complete!")
  }
}

