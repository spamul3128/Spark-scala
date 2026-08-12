package com.sparklearn

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * Lesson 4: Aggregation Examples
 *
 * Demonstrates:
 * - groupBy with multiple aggregations
 * - pivot tables
 * - rollup and cube
 * - User Defined Functions (UDFs)
 * - collect_list, collect_set
 */
object AggregationExamples {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 50)
    println("  LESSON 4: AGGREGATION PATTERNS")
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

    // --- Multiple Aggregations ---
    println("\n--- Multiple Aggregations by Department ---")
    employeesDF.groupBy("department")
      .agg(
        count("*").as("total_employees"),
        round(avg("salary"), 2).as("avg_salary"),
        round(stddev("salary"), 2).as("stddev_salary"),
        min("salary").as("min_salary"),
        max("salary").as("max_salary"),
        round(sum("salary"), 2).as("total_payroll")
      )
      .orderBy(col("avg_salary").desc)
      .show()

    // --- Pivot Table ---
    println("\n--- Pivot: Employee count by city and department ---")
    employeesDF.groupBy("city")
      .pivot("department")
      .agg(count("*"))
      .na.fill(0)
      .orderBy("city")
      .show()

    println("\n--- Pivot: Average salary by city and department ---")
    employeesDF.groupBy("city")
      .pivot("department")
      .agg(round(avg("salary"), 0))
      .na.fill(0)
      .orderBy("city")
      .show()

    // --- Rollup (subtotals) ---
    println("\n--- Rollup: Department and City subtotals ---")
    employeesDF.rollup("department", "city")
      .agg(
        count("*").as("count"),
        round(avg("salary"), 2).as("avg_salary")
      )
      .orderBy("department", "city")
      .show(20)

    // --- Cube (all combinations) ---
    println("\n--- Cube: All dimension combinations ---")
    employeesDF.cube("department", "city")
      .agg(count("*").as("count"))
      .orderBy("department", "city")
      .show(10)

    // --- Collect List / Set ---
    println("\n--- Collect employees per department ---")
    employeesDF.groupBy("department")
      .agg(
        collect_list("name").as("employees"),
        collect_set("city").as("cities")
      )
      .show(false)

    // --- Transaction aggregations ---
    println("\n--- Transaction Stats by Status ---")
    transactionsDF.groupBy("status")
      .agg(
        count("*").as("count"),
        round(sum("amount"), 2).as("total_amount"),
        round(avg("amount"), 2).as("avg_amount"),
        sum("quantity").as("total_items")
      )
      .show()

    // --- UDF Example ---
    println("\n--- User Defined Function (UDF) ---")
    val salaryGrade = udf((salary: Double) => {
      salary match {
        case s if s >= 120000 => "A+"
        case s if s >= 100000 => "A"
        case s if s >= 90000  => "B"
        case s if s >= 80000  => "C"
        case _                => "D"
      }
    })

    employeesDF
      .withColumn("grade", salaryGrade(col("salary")))
      .groupBy("grade")
      .agg(
        count("*").as("count"),
        round(avg("salary"), 2).as("avg_salary")
      )
      .orderBy("grade")
      .show()

    // --- Conditional Aggregation ---
    println("\n--- Conditional Aggregation ---")
    employeesDF.agg(
      count(when(col("department") === "Engineering", true)).as("engineering_count"),
      count(when(col("department") === "Sales", true)).as("sales_count"),
      count(when(col("department") === "Marketing", true)).as("marketing_count"),
      round(avg(when(col("city") === "San Francisco", col("salary"))), 2).as("sf_avg_salary"),
      round(avg(when(col("city") === "New York", col("salary"))), 2).as("ny_avg_salary")
    ).show()

    println("\n✓ Aggregation Examples complete!")
  }
}

