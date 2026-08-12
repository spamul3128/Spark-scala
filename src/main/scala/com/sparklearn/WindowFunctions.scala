package com.sparklearn

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * Lesson 6: Window Functions
 *
 * Demonstrates:
 * - ROW_NUMBER, RANK, DENSE_RANK
 * - LAG, LEAD
 * - Running totals (cumulative sum)
 * - Moving averages
 * - NTILE (percentiles)
 * - FIRST_VALUE, LAST_VALUE
 */
object WindowFunctions {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 50)
    println("  LESSON 6: WINDOW FUNCTIONS")
    println("=" * 50)

    import spark.implicits._

    val employeesDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/employees.csv")

    val transactionsDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/transactions.csv")

    // --- ROW_NUMBER ---
    println("\n--- ROW_NUMBER: Rank within department by salary ---")
    val deptWindow = Window.partitionBy("department").orderBy(col("salary").desc)

    employeesDF
      .withColumn("rank_in_dept", row_number().over(deptWindow))
      .select("name", "department", "salary", "rank_in_dept")
      .orderBy("department", "rank_in_dept")
      .show(15)

    // --- RANK vs DENSE_RANK ---
    println("\n--- RANK vs DENSE_RANK (showing difference with ties) ---")
    val salaryWindow = Window.orderBy(col("salary").desc)

    employeesDF
      .withColumn("row_num", row_number().over(salaryWindow))
      .withColumn("rank", rank().over(salaryWindow))
      .withColumn("dense_rank", dense_rank().over(salaryWindow))
      .select("name", "salary", "row_num", "rank", "dense_rank")
      .show(10)

    // --- Top N per group ---
    println("\n--- Top 2 earners per department ---")
    employeesDF
      .withColumn("rank", row_number().over(deptWindow))
      .filter(col("rank") <= 2)
      .select("name", "department", "salary", "rank")
      .orderBy("department", "rank")
      .show()

    // --- LAG and LEAD ---
    println("\n--- LAG/LEAD: Compare with previous/next transaction ---")
    val timeWindow = Window.partitionBy("customer_id").orderBy("transaction_date")

    transactionsDF
      .filter(col("customer_id") === "C101")
      .withColumn("prev_amount", lag("amount", 1).over(timeWindow))
      .withColumn("next_amount", lead("amount", 1).over(timeWindow))
      .withColumn("change_from_prev",
        round(col("amount") - col("prev_amount"), 2))
      .select("transaction_id", "transaction_date", "amount",
              "prev_amount", "next_amount", "change_from_prev")
      .show()

    // --- Running Total (Cumulative Sum) ---
    println("\n--- Running Total: Cumulative revenue ---")
    val dateWindow = Window.orderBy("transaction_date")
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    transactionsDF
      .filter(col("status") === "completed")
      .withColumn("running_total", round(sum("amount").over(dateWindow), 2))
      .withColumn("running_count", count("*").over(dateWindow))
      .select("transaction_id", "transaction_date", "amount",
              "running_total", "running_count")
      .show(10)

    // --- Moving Average ---
    println("\n--- Moving Average: 3-transaction rolling average ---")
    val movingWindow = Window.orderBy("transaction_date")
      .rowsBetween(-2, 0)  // current row and 2 preceding

    transactionsDF
      .filter(col("status") === "completed")
      .withColumn("moving_avg_3", round(avg("amount").over(movingWindow), 2))
      .select("transaction_id", "transaction_date", "amount", "moving_avg_3")
      .show(10)

    // --- NTILE (Percentiles/Quartiles) ---
    println("\n--- NTILE: Salary quartiles ---")
    val ntileWindow = Window.orderBy(col("salary"))

    employeesDF
      .withColumn("quartile", ntile(4).over(ntileWindow))
      .groupBy("quartile")
      .agg(
        count("*").as("count"),
        min("salary").as("min_salary"),
        max("salary").as("max_salary"),
        round(avg("salary"), 2).as("avg_salary")
      )
      .orderBy("quartile")
      .show()

    // --- Percent Rank ---
    println("\n--- PERCENT_RANK: Salary percentile ---")
    employeesDF
      .withColumn("percentile", round(percent_rank().over(salaryWindow) * 100, 1))
      .select("name", "department", "salary", "percentile")
      .orderBy(col("salary").desc)
      .show(10)

    // --- Department-level window stats ---
    println("\n--- Department stats alongside each row ---")
    val deptStatsWindow = Window.partitionBy("department")

    employeesDF
      .withColumn("dept_avg", round(avg("salary").over(deptStatsWindow), 2))
      .withColumn("dept_max", max("salary").over(deptStatsWindow))
      .withColumn("diff_from_avg", round(col("salary") - col("dept_avg"), 2))
      .withColumn("pct_of_max", round(col("salary") / col("dept_max") * 100, 1))
      .select("name", "department", "salary", "dept_avg", "diff_from_avg", "pct_of_max")
      .orderBy(col("department"), col("salary").desc)
      .show(15)

    println("\n✓ Window Functions complete!")
  }
}

