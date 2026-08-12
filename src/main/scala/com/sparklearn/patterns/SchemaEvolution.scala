package com.sparklearn.patterns

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types._

/**
 * Interview Pattern: Schema Evolution & Data Quality
 *
 * Covers: Schema merging, handling missing columns, null handling,
 * data validation frameworks, type coercion.
 */
object SchemaEvolution {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 60)
    println("  PATTERN: SCHEMA EVOLUTION & DATA QUALITY")
    println("=" * 60)

    import spark.implicits._

    // ===== SCHEMA EVOLUTION =====
    println("\n--- 1. HANDLING SCHEMA CHANGES ---")

    // Simulating V1 schema (original)
    val v1Data = Seq(
      (1, "Alice", 90000),
      (2, "Bob", 85000)
    ).toDF("id", "name", "salary")

    // V2 schema adds new columns
    val v2Data = Seq(
      (3, "Charlie", 95000, "Engineering", "2023-01-01"),
      (4, "Diana", 88000, "Sales", "2023-02-15")
    ).toDF("id", "name", "salary", "department", "hire_date")

    // Problem: Can't directly union different schemas
    println("V1 Schema: " + v1Data.schema.simpleString)
    println("V2 Schema: " + v2Data.schema.simpleString)

    // Solution 1: Add missing columns with defaults
    println("\n  Solution: Add missing columns with nulls/defaults")
    val v1WithNewCols = v1Data
      .withColumn("department", lit(null).cast(StringType))
      .withColumn("hire_date", lit(null).cast(StringType))

    val unified = v1WithNewCols.union(v2Data)
    println("Unified data:")
    unified.show()

    // Solution 2: Dynamic schema alignment
    println("\n--- 2. DYNAMIC SCHEMA ALIGNMENT ---")

    def alignSchemas(source: org.apache.spark.sql.DataFrame,
                     target: org.apache.spark.sql.DataFrame): org.apache.spark.sql.DataFrame = {
      val targetCols = target.columns.toSet
      val sourceCols = source.columns.toSet

      // Add missing columns to source
      var aligned = source
      (targetCols -- sourceCols).foreach { colName =>
        val colType = target.schema(colName).dataType
        aligned = aligned.withColumn(colName, lit(null).cast(colType))
      }

      // Select in target's column order
      aligned.select(target.columns.map(col): _*)
    }

    val aligned = alignSchemas(v1Data, v2Data)
    println("Dynamically aligned:")
    aligned.show()

    // ===== NULL HANDLING PATTERNS =====
    println("\n--- 3. NULL HANDLING PATTERNS ---")

    val dataWithNulls = Seq(
      (1, Some("Alice"), Some(90000), Some("Engineering")),
      (2, Some("Bob"), None, Some("Sales")),
      (3, None, Some(95000), None),
      (4, Some("Diana"), Some(0), Some("Marketing")),
      (5, Some("Eve"), Some(-1), Some(""))
    ).toDF("id", "name", "salary", "department")

    println("Data with nulls and bad values:")
    dataWithNulls.show()

    // Fill nulls
    val filled = dataWithNulls
      .na.fill(Map(
        "name" -> "Unknown",
        "salary" -> 0,
        "department" -> "Unassigned"
      ))
    println("After na.fill:")
    filled.show()

    // Drop rows with any null
    println(s"After dropna (any): ${dataWithNulls.na.drop("any").count()} rows")
    println(s"After dropna (all): ${dataWithNulls.na.drop("all").count()} rows")

    // Replace specific values
    val cleaned = dataWithNulls
      .na.replace("salary", Map(0 -> -1, -1 -> 0))
    println("After na.replace:")
    cleaned.show()

    // ===== DATA VALIDATION FRAMEWORK =====
    println("\n--- 4. DATA VALIDATION FRAMEWORK ---")

    val rawOrders = Seq(
      (1, "O001", 100.0, "2023-01-01", "completed"),
      (2, "O002", -50.0, "2023-01-02", "completed"),   // Invalid: negative amount
      (3, "O003", 200.0, "invalid-date", "completed"), // Invalid: bad date
      (4, "O004", 0.0, "2023-01-04", "completed"),     // Suspicious: zero amount
      (5, "O005", 150.0, "2023-01-05", "unknown"),     // Invalid: unknown status
      (6, "O006", 99999999.0, "2023-01-06", "completed"), // Suspicious: too large
      (7, "", 75.0, "2023-01-07", "completed"),        // Invalid: empty order_id
      (8, "O008", 50.0, "2023-01-08", "pending")       // Valid
    ).toDF("id", "order_id", "amount", "date_str", "status")

    // Validation rules
    val validated = rawOrders
      .withColumn("is_valid_amount", col("amount") > 0 && col("amount") < 1000000)
      .withColumn("is_valid_status", col("status").isin("completed", "pending", "cancelled"))
      .withColumn("is_valid_order_id", length(col("order_id")) > 0)
      .withColumn("is_valid_date", to_date(col("date_str"), "yyyy-MM-dd").isNotNull)
      .withColumn("is_valid",
        col("is_valid_amount") && col("is_valid_status") &&
        col("is_valid_order_id") && col("is_valid_date"))

    println("Validation Results:")
    validated.select("id", "order_id", "amount", "is_valid_amount",
                     "is_valid_status", "is_valid_date", "is_valid").show()

    // Separate good and bad records
    val goodRecords = validated.filter(col("is_valid"))
    val badRecords = validated.filter(!col("is_valid"))

    println(s"Valid records: ${goodRecords.count()}")
    println(s"Invalid records: ${badRecords.count()}")

    // Quality metrics
    println("\nData Quality Summary:")
    println(f"  Valid amount: ${validated.filter(col("is_valid_amount")).count()}/${validated.count()}")
    println(f"  Valid status: ${validated.filter(col("is_valid_status")).count()}/${validated.count()}")
    println(f"  Valid date:   ${validated.filter(col("is_valid_date")).count()}/${validated.count()}")
    println(f"  Overall:      ${goodRecords.count()}/${validated.count()} " +
      f"(${goodRecords.count() * 100.0 / validated.count()}%.1f%%)")

    // ===== TYPE SAFE OPERATIONS WITH DATASETS =====
    println("\n--- 5. TYPE-SAFE DATASETS ---")
    println("""
    |  API        | Type Safety | Performance | Use Case                |
    |-------------|-------------|-------------|-------------------------|
    | RDD         | Full        | Lowest      | Custom transformations  |
    | DataFrame   | None        | Highest     | SQL-like operations     |
    | Dataset[T]  | Full        | High        | Best of both worlds     |
    """.stripMargin)

    // Using DataFrame with case class-like operations
    val employeeData = Seq(
      (1, "Alice", 90000.0),
      (2, "Bob", 85000.0),
      (3, "Charlie", 95000.0)
    ).toDF("id", "name", "salary")

    // Type-safe-like operations using DataFrame API
    val highEarners = employeeData
      .filter(col("salary") > 88000)
      .withColumn("new_salary", col("salary") * 1.1)
      .select("name", "new_salary")

    println("High earners with raise:")
    highEarners.show()

    println("\n✓ Schema Evolution & Data Quality complete!")
  }
}

