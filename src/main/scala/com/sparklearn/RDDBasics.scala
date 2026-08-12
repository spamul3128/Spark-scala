package com.sparklearn

import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD

/**
 * Lesson 1: RDD Basics
 *
 * Demonstrates:
 * - Creating RDDs from collections and files
 * - Transformations: map, filter, flatMap, reduceByKey
 * - Actions: collect, count, reduce, take
 * - Caching and persistence
 */
object RDDBasics {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 50)
    println("  LESSON 1: RDD BASICS")
    println("=" * 50)

    val sc = spark.sparkContext

    // --- Creating RDDs ---
    println("\n--- Creating RDDs from Collections ---")
    val numbers = sc.parallelize(1 to 100, 4)
    println(s"Created RDD with ${numbers.count()} elements in ${numbers.getNumPartitions} partitions")

    // --- Map Transformation ---
    println("\n--- Map: Square each number ---")
    val squares = numbers.map(x => x * x)
    println(s"First 10 squares: ${squares.take(10).mkString(", ")}")

    // --- Filter Transformation ---
    println("\n--- Filter: Even numbers only ---")
    val evens = numbers.filter(_ % 2 == 0)
    println(s"Count of even numbers: ${evens.count()}")
    println(s"First 10 evens: ${evens.take(10).mkString(", ")}")

    // --- FlatMap Transformation ---
    println("\n--- FlatMap: Split sentences into words ---")
    val sentences = sc.parallelize(Seq(
      "Apache Spark is fast",
      "Spark supports Scala Java Python",
      "RDDs are the fundamental data structure",
      "Transformations are lazy evaluations",
      "Actions trigger computation"
    ))
    val words = sentences.flatMap(_.split(" "))
    println(s"Total words: ${words.count()}")
    println(s"Sample words: ${words.take(8).mkString(", ")}")

    // --- ReduceByKey ---
    println("\n--- ReduceByKey: Word Count ---")
    val wordCounts = words
      .map(word => (word.toLowerCase, 1))
      .reduceByKey(_ + _)
      .sortBy(_._2, ascending = false)
    println("Top 5 words:")
    wordCounts.take(5).foreach { case (word, count) =>
      println(f"  $word%-20s : $count")
    }

    // --- Reduce Action ---
    println("\n--- Reduce: Sum of 1 to 100 ---")
    val sum = numbers.reduce(_ + _)
    println(s"Sum = $sum (expected: ${100 * 101 / 2})")

    // --- GroupByKey ---
    println("\n--- GroupByKey: Group by first letter ---")
    val groupedWords = words
      .map(w => (w.charAt(0).toLower, w))
      .groupByKey()
    println("Words starting with 's':")
    groupedWords.filter(_._1 == 's').collect().foreach { case (_, ws) =>
      println(s"  ${ws.mkString(", ")}")
    }

    // --- Set Operations ---
    println("\n--- Set Operations ---")
    val rdd1 = sc.parallelize(1 to 10)
    val rdd2 = sc.parallelize(5 to 15)
    println(s"Union: ${rdd1.union(rdd2).distinct().collect().sorted.mkString(", ")}")
    println(s"Intersection: ${rdd1.intersection(rdd2).collect().sorted.mkString(", ")}")
    println(s"Subtract (rdd1 - rdd2): ${rdd1.subtract(rdd2).collect().sorted.mkString(", ")}")

    // --- Aggregate ---
    println("\n--- Aggregate: Compute sum and count simultaneously ---")
    val (totalSum, totalCount) = numbers.aggregate((0L, 0L))(
      (acc, value) => (acc._1 + value, acc._2 + 1),
      (acc1, acc2) => (acc1._1 + acc2._1, acc1._2 + acc2._2)
    )
    println(s"Sum: $totalSum, Count: $totalCount, Average: ${totalSum.toDouble / totalCount}")

    // --- Caching ---
    println("\n--- Caching Demo ---")
    val expensiveRDD = numbers.map { x =>
      // Simulate expensive computation
      x * x + x
    }.cache()

    // First action triggers computation and caches
    val firstResult = expensiveRDD.count()
    println(s"First computation (cached): count = $firstResult")

    // Second action uses cache
    val secondResult = expensiveRDD.sum()
    println(s"Second computation (from cache): sum = ${secondResult.toLong}")

    expensiveRDD.unpersist()

    println("\n✓ RDD Basics complete!")
  }
}

