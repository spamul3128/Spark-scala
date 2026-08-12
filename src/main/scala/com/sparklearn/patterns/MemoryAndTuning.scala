package com.sparklearn.patterns

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * Interview Pattern: Memory Management & Troubleshooting
 *
 * Covers: OOM debugging, memory configuration, shuffle tuning,
 * small files problem, speculative execution, serialization.
 */
object MemoryAndTuning {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 60)
    println("  PATTERN: MEMORY MANAGEMENT & TUNING")
    println("=" * 60)

    import spark.implicits._

    // ===== SPARK MEMORY MODEL =====
    println("\n--- 1. SPARK MEMORY MODEL ---")
    println("""
    ┌────────────────────────────────────────────────────────────┐
    │                    EXECUTOR MEMORY                          │
    │                                                            │
    │  ┌──────────────────────────────────────────────────────┐  │
    │  │        Spark Memory (spark.memory.fraction = 0.6)    │  │
    │  │                                                      │  │
    │  │  ┌──────────────────┐  ┌──────────────────────────┐  │  │
    │  │  │  Storage Memory  │  │  Execution Memory        │  │  │
    │  │  │  (cached RDDs,   │  │  (shuffles, joins,       │  │  │
    │  │  │   broadcasts)    │◀▶│   sorts, aggregations)   │  │  │
    │  │  │                  │  │                          │  │  │
    │  │  │  50% (default)   │  │  50% (default)           │  │  │
    │  │  └──────────────────┘  └──────────────────────────┘  │  │
    │  └──────────────────────────────────────────────────────┘  │
    │                                                            │
    │  ┌──────────────────────────────────────────────────────┐  │
    │  │        User Memory (1 - spark.memory.fraction)       │  │
    │  │        (data structures, UDF variables, metadata)     │  │
    │  └──────────────────────────────────────────────────────┘  │
    │                                                            │
    │  ┌──────────────────────────────────────────────────────┐  │
    │  │        Reserved Memory (300MB fixed)                  │  │
    │  └──────────────────────────────────────────────────────┘  │
    └────────────────────────────────────────────────────────────┘

    Key configs:
    - spark.executor.memory = 4g (total JVM heap)
    - spark.memory.fraction = 0.6 (60% for Spark operations)
    - spark.memory.storageFraction = 0.5 (initial storage/execution split)
    - spark.executor.memoryOverhead = max(384MB, 0.1 * executor.memory)
    """)

    // ===== COMMON OOM SCENARIOS =====
    println("\n--- 2. COMMON OOM SCENARIOS & SOLUTIONS ---")
    println("""
    ┌──────────────────────────────────────────────────────────────────────┐
    │  Scenario                │ Cause                 │ Solution           │
    ├──────────────────────────┼───────────────────────┼────────────────────┤
    │  Driver OOM              │ collect() too much    │ Use take(n)        │
    │                          │ data                  │ or limit()         │
    ├──────────────────────────┼───────────────────────┼────────────────────┤
    │  Executor OOM during     │ Data skew, large     │ Increase partitions│
    │  shuffle                 │ partitions            │ or salt keys       │
    ├──────────────────────────┼───────────────────────┼────────────────────┤
    │  Executor OOM during     │ Broadcast too large   │ Reduce broadcast   │
    │  broadcast               │ table                 │ threshold          │
    ├──────────────────────────┼───────────────────────┼────────────────────┤
    │  GC overhead             │ Too many objects      │ Use Kryo, tungsten │
    │                          │ in old gen            │ reduce partitions  │
    ├──────────────────────────┼───────────────────────┼────────────────────┤
    │  Container killed        │ Off-heap memory       │ Increase overhead  │
    │  by YARN                 │ exceeded              │ spark.executor.    │
    │                          │                       │ memoryOverhead     │
    └──────────────────────────────────────────────────────────────────────┘
    """)

    // ===== SHUFFLE OPTIMIZATION =====
    println("\n--- 3. SHUFFLE OPTIMIZATION ---")
    println("""
    Shuffle is the MOST EXPENSIVE operation in Spark!

    Key shuffle configs:
    - spark.sql.shuffle.partitions = 200 (default, often too high/low)
    - spark.shuffle.compress = true
    - spark.shuffle.spill.compress = true

    Rules of thumb:
    - Target partition size: 128MB - 200MB
    - Number of partitions: 2-3x number of cores
    - For small data: reduce shuffle partitions (e.g., 20)
    - For large data: increase (e.g., 1000+)

    Operations that cause shuffle:
    - groupByKey, reduceByKey
    - join (except broadcast)
    - repartition
    - distinct
    - sort/orderBy
    """)

    // Demonstrate partition tuning
    val largeDF = spark.range(1000000).toDF("id")
      .withColumn("key", (col("id") % 100).cast("string"))
      .withColumn("value", rand())

    println(s"\nDefault shuffle partitions: ${spark.conf.get("spark.sql.shuffle.partitions")}")

    // Set optimal shuffle partitions
    spark.conf.set("spark.sql.shuffle.partitions", "10")

    val grouped = largeDF.groupBy("key").agg(sum("value"))
    println(s"Partitions after groupBy: ${grouped.rdd.getNumPartitions}")

    // Reset
    spark.conf.set("spark.sql.shuffle.partitions", "200")

    // ===== SMALL FILES PROBLEM =====
    println("\n--- 4. SMALL FILES PROBLEM ---")
    println("""
    Problem: Too many small files = slow reads (filesystem overhead)

    ┌─────────────────────────────────────────────────────────────────┐
    │  Cause                     │ Solution                           │
    ├────────────────────────────┼────────────────────────────────────┤
    │  Too many partitions on    │ coalesce(n) before write           │
    │  write                     │                                    │
    ├────────────────────────────┼────────────────────────────────────┤
    │  Streaming micro-batches   │ Compact files periodically          │
    │  writing small files       │ (scheduled compaction job)         │
    ├────────────────────────────┼────────────────────────────────────┤
    │  Over-partitioned by       │ Use repartition(n) before write    │
    │  high-cardinality column   │                                    │
    ├────────────────────────────┼────────────────────────────────────┤
    │  Reading small files       │ spark.sql.files.maxPartitionBytes  │
    │  (slow performance)        │ coalesce after read                │
    └─────────────────────────────────────────────────────────────────┘
    """)

    // Example: Compaction
    println("  File compaction pattern:")
    println("""
    // Before: 1000 small files
    val df = spark.read.parquet("input/with/many/small/files")

    // After: Controlled number of output files
    df.coalesce(10)  // or repartition(10) for even distribution
      .write.mode("overwrite")
      .parquet("output/compacted")

    // Target: ~128MB per file for optimal HDFS block alignment
    """)

    // ===== SERIALIZATION =====
    println("\n--- 5. SERIALIZATION ---")
    println("""
    ┌────────────────────────────────────────────────────────────┐
    │  Serializer     │ Speed  │ Size  │ Config                  │
    ├─────────────────┼────────┼───────┼─────────────────────────┤
    │  Java (default) │ Slow   │ Large │ (default)               │
    │  Kryo           │ Fast   │ Small │ spark.serializer=        │
    │                 │ (~10x) │(~2-5x)│ ...KryoSerializer       │
    └────────────────────────────────────────────────────────────┘

    // Enable Kryo
    spark.conf.set("spark.serializer",
      "org.apache.spark.serializer.KryoSerializer")

    // Register classes for best performance
    spark.conf.set("spark.kryo.registrationRequired", "false")

    // In SparkConf:
    conf.registerKryoClasses(Array(
      classOf[MyClass1],
      classOf[MyClass2]
    ))
    """)

    // ===== SPECULATIVE EXECUTION =====
    println("\n--- 6. SPECULATIVE EXECUTION ---")
    println("""
    Launches duplicate tasks for stragglers.

    spark.speculation = true
    spark.speculation.interval = 100ms
    spark.speculation.multiplier = 1.5  (task taking 1.5x median)
    spark.speculation.quantile = 0.75   (launch after 75% tasks done)

    When to enable:
    ✓ Heterogeneous cluster (different machine speeds)
    ✓ Network issues causing random slowdowns
    ✓ Shared cluster with noisy neighbors

    When NOT to enable:
    ✗ Non-idempotent writes (can cause duplicates!)
    ✗ Consistent task times (just wastes resources)
    """)

    // ===== KEY CONFIGURATION SUMMARY =====
    println("\n--- 7. ESSENTIAL SPARK CONFIGURATIONS ---")
    println("""
    ┌────────────────────────────────────────────────────────────────────────┐
    │  Category    │ Config                              │ Typical Value     │
    ├──────────────┼─────────────────────────────────────┼───────────────────┤
    │  Memory      │ spark.executor.memory               │ 4g-8g             │
    │              │ spark.driver.memory                  │ 2g-4g             │
    │              │ spark.memory.fraction                │ 0.6               │
    │              │ spark.executor.memoryOverhead        │ 1g (for PySpark)  │
    ├──────────────┼─────────────────────────────────────┼───────────────────┤
    │  Parallelism │ spark.executor.cores                │ 4-5               │
    │              │ spark.sql.shuffle.partitions         │ 2-3x total cores  │
    │              │ spark.default.parallelism            │ 2x total cores    │
    ├──────────────┼─────────────────────────────────────┼───────────────────┤
    │  Shuffle     │ spark.sql.autoBroadcastJoinThreshold│ 10MB (default)    │
    │              │ spark.shuffle.compress               │ true              │
    │              │ spark.sql.adaptive.enabled           │ true (Spark 3+)   │
    ├──────────────┼─────────────────────────────────────┼───────────────────┤
    │  I/O         │ spark.sql.files.maxPartitionBytes   │ 128MB             │
    │              │ spark.sql.parquet.compression.codec  │ snappy/zstd       │
    └────────────────────────────────────────────────────────────────────────┘
    """)

    // ===== DEBUGGING TIPS =====
    println("\n--- 8. DEBUGGING SLOW JOBS ---")
    println("""
    Step-by-step debugging:

    1. Check Spark UI → Stages tab
       - Which stage is slow?
       - Are tasks evenly distributed? (check max vs median)

    2. Check for data skew
       - If max task time >> median → DATA SKEW
       - Solution: salt keys, repartition, or isolate hot keys

    3. Check for spill
       - Shuffle Spill (Memory) vs Shuffle Spill (Disk)
       - If spilling → increase executor memory or partitions

    4. Check GC time
       - If GC > 10% of task time → reduce partition size
       - Try G1GC: -XX:+UseG1GC

    5. Check shuffle read/write
       - Large shuffle → optimize joins (broadcast, bucketing)
       - Many small tasks → coalesce
    """)

    println("\n✓ Memory & Tuning complete!")
  }
}

