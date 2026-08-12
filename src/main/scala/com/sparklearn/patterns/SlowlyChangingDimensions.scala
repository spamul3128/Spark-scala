package com.sparklearn.patterns

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types._

/**
 * Interview Pattern: Slowly Changing Dimensions (SCD)
 *
 * One of the most frequently asked data engineering interview topics.
 * Implements SCD Type 1, Type 2, and Type 3.
 */
object SlowlyChangingDimensions {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 60)
    println("  PATTERN: SLOWLY CHANGING DIMENSIONS (SCD)")
    println("=" * 60)

    import spark.implicits._

    // ===== SCD TYPE 1: Overwrite =====
    println("\n--- SCD TYPE 1: OVERWRITE (No history) ---")
    println("Simply replace old values with new values")

    val existingCustomers = Seq(
      (1, "Alice", "New York", "alice@email.com", "2023-01-01"),
      (2, "Bob", "Chicago", "bob@email.com", "2023-01-01"),
      (3, "Charlie", "Austin", "charlie@email.com", "2023-01-01")
    ).toDF("customer_id", "name", "city", "email", "effective_date")

    val updates = Seq(
      (1, "Alice", "San Francisco", "alice.new@email.com", "2023-06-01"), // City & email changed
      (2, "Bob", "Chicago", "bob@email.com", "2023-06-01"),               // No change
      (4, "Diana", "Boston", "diana@email.com", "2023-06-01")             // New customer
    ).toDF("customer_id", "name", "city", "email", "effective_date")

    // SCD Type 1: Left anti + union
    val unchanged = existingCustomers
      .join(updates, Seq("customer_id"), "left_anti")

    val scdType1Result = unchanged.union(updates)

    println("Before:")
    existingCustomers.show()
    println("Updates:")
    updates.show()
    println("After SCD Type 1:")
    scdType1Result.orderBy("customer_id").show()

    // ===== SCD TYPE 2: Add new row (Full History) =====
    println("\n--- SCD TYPE 2: ADD NEW ROW (Full history) ---")
    println("Keep all historical versions with effective dates")

    val existingDim = Seq(
      (1, "Alice", "New York", 90000, "2023-01-01", "9999-12-31", true),
      (2, "Bob", "Chicago", 85000, "2023-01-01", "9999-12-31", true),
      (3, "Charlie", "Austin", 95000, "2023-01-01", "9999-12-31", true)
    ).toDF("emp_id", "name", "city", "salary", "start_date", "end_date", "is_current")

    val newRecords = Seq(
      (1, "Alice", "San Francisco", 105000, "2023-06-01"), // Alice moved + raise
      (3, "Charlie", "Austin", 110000, "2023-06-01")       // Charlie got a raise
    ).toDF("emp_id", "name", "city", "salary", "change_date")

    // Step 1: Identify changed records
    val changedIds = newRecords.select("emp_id").distinct()

    // Step 2: Close existing records (set end_date, is_current = false)
    val closedRecords = existingDim
      .join(changedIds, Seq("emp_id"), "inner")
      .withColumn("end_date", lit("2023-05-31"))
      .withColumn("is_current", lit(false))

    // Step 3: Create new current records
    val newCurrentRecords = newRecords
      .withColumn("start_date", col("change_date"))
      .withColumn("end_date", lit("9999-12-31"))
      .withColumn("is_current", lit(true))
      .drop("change_date")

    // Step 4: Union unchanged + closed + new
    val unchangedRecords = existingDim
      .join(changedIds, Seq("emp_id"), "left_anti")

    val scdType2Result = unchangedRecords
      .union(closedRecords)
      .union(newCurrentRecords)
      .orderBy("emp_id", "start_date")

    println("SCD Type 2 Result (Full History):")
    scdType2Result.show(truncate = false)
    println("Note: Alice has 2 rows - historical + current")

    // Query: Get current state
    println("Current state (is_current = true):")
    scdType2Result.filter(col("is_current") === true).show()

    // Query: Point-in-time lookup
    println("Point-in-time: State as of 2023-03-15:")
    scdType2Result
      .filter(col("start_date") <= "2023-03-15" && col("end_date") >= "2023-03-15")
      .show()

    // ===== SCD TYPE 3: Add new column =====
    println("\n--- SCD TYPE 3: ADD NEW COLUMN (Limited history) ---")
    println("Keep only previous and current values")

    val scdType3 = Seq(
      (1, "Alice", "San Francisco", "New York", 105000, 90000),
      (2, "Bob", "Chicago", "Chicago", 85000, 85000),
      (3, "Charlie", "Austin", "Austin", 110000, 95000)
    ).toDF("emp_id", "name", "current_city", "previous_city",
           "current_salary", "previous_salary")

    println("SCD Type 3 (current + previous columns):")
    scdType3.show()

    // ===== COMPARISON =====
    println("\n--- SCD TYPE COMPARISON ---")
    println("""
    |  Type  | History | Storage | Complexity | Use Case                    |
    |--------|---------|---------|------------|-----------------------------|
    | Type 1 | None    | Low     | Low        | Corrections, non-critical   |
    | Type 2 | Full    | High    | High       | Audit trails, regulations   |
    | Type 3 | Limited | Medium  | Medium     | Only need prev + current    |
    | Type 4 | Full    | High    | High       | Separate history table       |
    | Type 6 | Full    | High    | High       | Hybrid (1+2+3 combined)     |
    """.stripMargin)

    println("\n✓ Slowly Changing Dimensions complete!")
  }
}

