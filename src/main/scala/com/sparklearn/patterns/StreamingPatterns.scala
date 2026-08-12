package com.sparklearn.patterns

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * Interview Pattern: Real-time & Batch Processing Patterns
 *
 * Covers: Lambda architecture, Kappa architecture, exactly-once semantics,
 * watermarking, late data handling, checkpoint/recovery patterns.
 */
object StreamingPatterns {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 60)
    println("  PATTERN: STREAMING & PROCESSING PATTERNS")
    println("=" * 60)

    import spark.implicits._

    // ===== LAMBDA ARCHITECTURE SIMULATION =====
    println("\n--- 1. LAMBDA ARCHITECTURE ---")
    println("""
    ┌──────────────────────────────────────────────────────────┐
    │                  LAMBDA ARCHITECTURE                       │
    │                                                          │
    │  Raw Data ─┬──▶ [Batch Layer]  ──▶ Batch View ──┐       │
    │            │    (reprocess all)                   │       │
    │            │                                     ├──▶ Query│
    │            └──▶ [Speed Layer]  ──▶ Real-time   ──┘       │
    │                 (process new)       View                  │
    │                                                          │
    │  Serving Layer: Merge batch + speed views                │
    └──────────────────────────────────────────────────────────┘
    """)

    // Simulate batch view (historical aggregation)
    val batchView = Seq(
      ("2023-01-01", "ProductA", 5000.0, 50),
      ("2023-01-01", "ProductB", 3000.0, 30),
      ("2023-01-02", "ProductA", 6000.0, 60),
      ("2023-01-02", "ProductB", 4000.0, 40)
    ).toDF("date", "product", "total_revenue", "total_orders")

    // Simulate speed layer (real-time incremental)
    val speedView = Seq(
      ("2023-01-03", "ProductA", 2500.0, 25),
      ("2023-01-03", "ProductB", 1500.0, 15)
    ).toDF("date", "product", "total_revenue", "total_orders")

    // Serving layer: merge
    val servingLayer = batchView.union(speedView)
    println("Serving Layer (batch + speed merged):")
    servingLayer.show()

    // ===== EXACTLY-ONCE SEMANTICS =====
    println("\n--- 2. EXACTLY-ONCE PROCESSING (Idempotent Writes) ---")
    println("""
    Three guarantees:
    ┌──────────────────────────────────────────────────────┐
    │ At-most-once  : May lose data (fastest)              │
    │ At-least-once : May duplicate (medium)               │
    │ Exactly-once  : No loss, no duplicates (complex)     │
    └──────────────────────────────────────────────────────┘

    Techniques for exactly-once in Spark:
    1. Idempotent writes (overwrite partition)
    2. Checkpointing + WAL
    3. Transactional writes (Delta Lake/Iceberg)
    4. Deduplication with watermark
    """)

    // Idempotent write pattern
    val newData = Seq(
      ("2023-01-03", "ProductA", 100.0),
      ("2023-01-03", "ProductB", 200.0)
    ).toDF("date", "product", "amount")

    // Overwrite specific partition (idempotent - safe to re-run)
    println("Idempotent write: overwrite partition for date=2023-01-03")
    println("""
    df.write
      .mode("overwrite")
      .partitionBy("date")
      .option("partitionOverwriteMode", "dynamic")
      .parquet("output/path")
    """)

    // ===== WATERMARKING (Late Data Handling) =====
    println("\n--- 3. WATERMARKING (Late Data Handling) ---")
    println("""
    Watermark defines how late data can arrive:

    spark.readStream
      .format("kafka")
      .load()
      .withWatermark("event_time", "10 minutes")
      .groupBy(window(col("event_time"), "5 minutes"))
      .count()

    Events arriving > 10 minutes late are DROPPED.
    State for windows older than watermark is CLEANED UP.

    ┌──────────────────────────────────────────────────┐
    │ Time:    t=0   t=5   t=10  t=15  t=20           │
    │ Window:  [0,5] [5,10] [10,15] [15,20]           │
    │                                                  │
    │ At t=15 with watermark=10min:                    │
    │   - Events for t>=5 : ACCEPTED                   │
    │   - Events for t<5  : DROPPED (too late)         │
    │   - State for [0,5] : CLEANED UP                 │
    └──────────────────────────────────────────────────┘
    """)

    // ===== MICRO-BATCH vs CONTINUOUS =====
    println("\n--- 4. PROCESSING MODES ---")
    println("""
    ┌────────────────────────────────────────────────────────────┐
    │  Mode          │ Latency      │ Throughput │ Exactly-Once  │
    ├────────────────┼──────────────┼────────────┼───────────────┤
    │  Micro-batch   │ ~100ms-sec   │ High       │ Yes           │
    │  Continuous    │ ~1ms         │ Lower      │ At-least-once │
    │  (experimental)│              │            │               │
    └────────────────────────────────────────────────────────────┘

    // Micro-batch (default)
    query.start()

    // Continuous mode (Spark 2.3+)
    query.trigger(Trigger.Continuous("1 second")).start()
    """)

    // ===== OUTPUT MODES =====
    println("\n--- 5. STRUCTURED STREAMING OUTPUT MODES ---")
    println("""
    ┌────────────────────────────────────────────────────────────────────┐
    │  Mode     │ Description              │ Use Case                    │
    ├───────────┼──────────────────────────┼─────────────────────────────┤
    │  Append   │ Only new rows            │ Simple inserts, no updates  │
    │  Complete │ Entire result table      │ Aggregations (full rewrite) │
    │  Update   │ Only changed rows        │ Aggregations (incremental)  │
    └────────────────────────────────────────────────────────────────────┘
    """)

    // ===== BATCH PROCESSING PATTERNS =====
    println("\n--- 6. BATCH PROCESSING PATTERNS ---")

    // Pattern: Incremental processing with high-water mark
    println("  Pattern: HIGH-WATER MARK (Incremental Loading)")
    println("""
    // Read last processed timestamp
    val lastProcessed = spark.read.text("checkpoint/hwm").first().getString(0)

    // Process only new data
    val newData = spark.read.parquet("source")
      .filter(col("updated_at") > lastProcessed)

    // Process...
    val result = transform(newData)
    result.write.mode("append").parquet("target")

    // Update high-water mark
    val newHWM = newData.agg(max("updated_at")).first().getString(0)
    spark.sparkContext.parallelize(Seq(newHWM)).saveAsTextFile("checkpoint/hwm_new")
    """)

    // Pattern: Backfill
    println("\n  Pattern: BACKFILL (Reprocess historical data)")
    val dates = spark.range(0, 30)
      .withColumn("date", date_add(lit("2023-01-01"), col("id").cast("int")))
      .select("date")

    println("  Generating 30 days of dates for backfill:")
    dates.show(5)
    println("""
    // Backfill pattern:
    dates.collect().foreach { row =>
      val date = row.getDate(0).toString
      processPartition(date)  // Process each day independently
    }
    """)

    // ===== CHECKPOINT & RECOVERY =====
    println("\n--- 7. CHECKPOINT & RECOVERY ---")
    println("""
    Checkpointing saves:
    1. Metadata: query progress, offsets
    2. State: aggregation state for stateful operations

    // Enable checkpointing
    query.option("checkpointLocation", "/path/to/checkpoint").start()

    Recovery behavior:
    - On restart: resumes from last committed offset
    - Exactly-once: replays from checkpoint
    - State recovery: restores aggregation state

    Best practices:
    - Use reliable storage (HDFS, S3)
    - Separate checkpoint per query
    - Don't share checkpoints between different queries
    """)

    println("\n✓ Streaming Patterns complete!")
  }
}

