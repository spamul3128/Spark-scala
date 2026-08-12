package com.sparklearn

import org.apache.spark.sql.{SparkSession, DataFrame, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * Lesson 2: DataFrame Operations
 *
 * Demonstrates:
 * - Reading CSV/JSON data
 * - Schema definition and inference
 * - Select, filter, withColumn
 * - Type casting and column operations
 * - Sorting and limiting
 * - Writing data in different formats
 */
object DataFrameOps {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 50)
    println("  LESSON 2: DATAFRAME OPERATIONS")
    println("=" * 50)

    import spark.implicits._

    // --- Reading CSV with schema inference ---
    println("\n--- Reading CSV with Schema Inference ---")
    val employeesDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/employees.csv")

    println("Schema:")
    employeesDF.printSchema()
    println(s"Row count: ${employeesDF.count()}")
    employeesDF.show(5)

    // --- Define explicit schema ---
    println("\n--- Explicit Schema Definition ---")
    val customSchema = StructType(Seq(
      StructField("id", IntegerType, nullable = false),
      StructField("name", StringType, nullable = false),
      StructField("age", IntegerType, nullable = true),
      StructField("department", StringType, nullable = true),
      StructField("salary", DoubleType, nullable = true),
      StructField("city", StringType, nullable = true),
      StructField("join_date", DateType, nullable = true)
    ))

    val employeesExplicit = spark.read
      .option("header", "true")
      .option("dateFormat", "yyyy-MM-dd")
      .schema(customSchema)
      .csv(s"$dataPath/employees.csv")

    employeesExplicit.printSchema()

    // --- Select and Project ---
    println("\n--- Select Columns ---")
    employeesDF.select("name", "department", "salary").show(5)

    // Select with expressions
    println("\n--- Select with Expressions ---")
    employeesDF.select(
      col("name"),
      col("salary"),
      (col("salary") * 1.1).as("salary_with_raise"),
      upper(col("department")).as("dept_upper")
    ).show(5)

    // --- Filter / Where ---
    println("\n--- Filter: Engineering dept with salary > 100000 ---")
    employeesDF
      .filter(col("department") === "Engineering" && col("salary") > 100000)
      .show()

    // Multiple filter conditions
    println("\n--- Filter: Age between 30 and 40 ---")
    employeesDF
      .where(col("age").between(30, 40))
      .select("name", "age", "department")
      .show(5)

    // --- WithColumn: Add/Modify columns ---
    println("\n--- WithColumn: Add computed columns ---")
    val enrichedDF = employeesDF
      .withColumn("salary_monthly", col("salary") / 12)
      .withColumn("experience_years",
        datediff(current_date(), col("join_date")) / 365)
      .withColumn("salary_band",
        when(col("salary") > 110000, "Senior")
          .when(col("salary") > 90000, "Mid")
          .otherwise("Junior"))

    enrichedDF.select("name", "salary", "salary_monthly", "salary_band").show(5)

    // --- Sorting ---
    println("\n--- Sort by salary descending ---")
    employeesDF
      .orderBy(col("salary").desc)
      .select("name", "department", "salary")
      .show(5)

    // --- Distinct and Drop Duplicates ---
    println("\n--- Distinct departments ---")
    employeesDF.select("department").distinct().show()

    println("\n--- Distinct cities ---")
    employeesDF.select("city").distinct().show()

    // --- Creating DataFrame from Seq ---
    println("\n--- Create DataFrame Programmatically ---")
    val programmingLanguages = Seq(
      ("Scala", 2004, "JVM", true),
      ("Python", 1991, "Interpreted", true),
      ("Java", 1995, "JVM", true),
      ("Rust", 2010, "Native", false),
      ("Go", 2009, "Native", false)
    ).toDF("language", "year", "platform", "spark_support")
    programmingLanguages.show()

    // --- Describe / Summary Statistics ---
    println("\n--- Summary Statistics ---")
    employeesDF.describe("age", "salary").show()

    // --- Writing Data ---
    println("\n--- Writing Data (Parquet format) ---")
    employeesDF
      .write
      .mode("overwrite")
      .partitionBy("department")
      .parquet(s"$dataPath/output/employees_parquet")
    println(s"Written to $dataPath/output/employees_parquet")

    println("\n✓ DataFrame Operations complete!")
  }
}

