package com.sparklearn.patterns

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * Interview Pattern: Handling Data Skew
 *
 * Data skew is one of the most common performance issues in Spark.
 * This demonstrates techniques to handle skewed joins and aggregations.
 */
object DataSkewHandling {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 60)
    println("  PATTERN: HANDLING DATA SKEW")
    println("=" * 60)

    import spark.implicits._

    // Simulate skewed data - 90% of records have key "hot_key"
    val skewedDF = (1 to 1000).map { i =>
      if (i <= 900) ("hot_key", i, s"value_$i")
      else (s"key_$i", i, s"value_$i")
    }.toDF("join_key", "id", "value")

    val lookupDF = Seq(
      ("hot_key", "Hot Key Description"),
      ("key_901", "Key 901 Desc"),
      ("key_950", "Key 950 Desc"),
      ("key_999", "Key 999 Desc")
    ).toDF("join_key", "description")

    println("\n--- Problem: Naive join with skewed data ---")
    println(s"Skewed distribution:")
    skewedDF.groupBy("join_key").count()
      .orderBy(col("count").desc)
      .show(5)

    // TECHNIQUE 1: Salting
    println("\n--- Solution 1: SALTING ---")
    println("Add random prefix to hot keys to distribute across partitions")

    val numSalts = 10

    // Salt the skewed side
    val saltedSkewed = skewedDF
      .withColumn("salt", (rand() * numSalts).cast("int"))
      .withColumn("salted_key", concat(col("join_key"), lit("_"), col("salt")))

    // Explode the lookup side to match all salt values
    val explodedLookup = lookupDF
      .withColumn("salt", explode(lit((0 until numSalts).toArray)))
      .withColumn("salted_key", concat(col("join_key"), lit("_"), col("salt")))

    val saltedResult = saltedSkewed
      .join(explodedLookup.drop("join_key", "salt"), Seq("salted_key"), "left")
      .drop("salted_key", "salt")

    println(s"Salted join result count: ${saltedResult.count()}")
    saltedResult.show(5)

    // TECHNIQUE 2: Broadcast join for small table
    println("\n--- Solution 2: BROADCAST JOIN ---")
    println("Broadcast small table to all executors (avoid shuffle)")

    val broadcastResult = skewedDF
      .join(broadcast(lookupDF), Seq("join_key"), "left")

    println(s"Broadcast join result: ${broadcastResult.count()}")
    broadcastResult.show(5)

    // TECHNIQUE 3: Isolate and union
    println("\n--- Solution 3: ISOLATE HOT KEYS ---")
    println("Process hot keys separately, then union results")

    val hotKeys = Set("hot_key")

    // Process hot key partition with broadcast
    val hotPartition = skewedDF.filter(col("join_key").isin(hotKeys.toSeq: _*))
      .join(broadcast(lookupDF.filter(col("join_key").isin(hotKeys.toSeq: _*))),
            Seq("join_key"), "left")

    // Process non-hot partition normally
    val coldPartition = skewedDF.filter(!col("join_key").isin(hotKeys.toSeq: _*))
      .join(lookupDF.filter(!col("join_key").isin(hotKeys.toSeq: _*)),
            Seq("join_key"), "left")

    val isolatedResult = hotPartition.union(coldPartition)
    println(s"Isolated approach result: ${isolatedResult.count()}")

    // TECHNIQUE 4: Adaptive Query Execution (AQE) - Spark 3.x
    println("\n--- Solution 4: ADAPTIVE QUERY EXECUTION (Spark 3.x) ---")
    println("Enable with: spark.sql.adaptive.enabled = true")
    println("  - spark.sql.adaptive.skewJoin.enabled = true")
    println("  - spark.sql.adaptive.skewJoin.skewedPartitionFactor = 5")
    println("  - spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes = 256MB")

    println("\n✓ Data Skew Handling complete!")
  }
}

