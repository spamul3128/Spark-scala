package com.sparklearn

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * Lesson 5: DataFrame Joins
 *
 * Demonstrates:
 * - Inner join
 * - Left/Right outer join
 * - Full outer join
 * - Cross join
 * - Self join
 * - Anti join / Semi join
 * - Multiple join conditions
 */
object JoinExamples {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 50)
    println("  LESSON 5: JOIN OPERATIONS")
    println("=" * 50)

    import spark.implicits._

    val transactionsDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/transactions.csv")

    val productsDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/products.csv")

    // Create customer data
    val customersDF = Seq(
      ("C101", "Alice", "Premium", "New York"),
      ("C102", "Bob", "Standard", "Chicago"),
      ("C103", "Charlie", "Premium", "San Francisco"),
      ("C104", "Diana", "Standard", "Austin"),
      ("C105", "Eve", "Premium", "New York"),
      ("C106", "Frank", "Standard", "Chicago"),
      ("C107", "Grace", "Premium", "San Francisco"),
      ("C108", "Henry", "Standard", "Austin"),
      ("C109", "Ivy", "Standard", "New York"),
      ("C110", "Jack", "Premium", "Chicago"),
      ("C120", "NoTransaction", "Standard", "Boston")  // Customer with no transactions
    ).toDF("customer_id", "customer_name", "tier", "location")

    println("\n--- Transactions ---")
    transactionsDF.show(5)
    println("\n--- Products ---")
    productsDF.show(5)
    println("\n--- Customers ---")
    customersDF.show(5)

    // --- Inner Join ---
    println("\n--- INNER JOIN: Transactions with Product Details ---")
    val innerJoin = transactionsDF
      .join(productsDF, Seq("product_id"), "inner")
      .select("transaction_id", "product_name", "category", "amount", "quantity")
    innerJoin.show(10)
    println(s"Inner join result count: ${innerJoin.count()}")

    // --- Left Outer Join ---
    println("\n--- LEFT JOIN: All customers with their transactions ---")
    val leftJoin = customersDF
      .join(transactionsDF, Seq("customer_id"), "left")
      .select("customer_name", "tier", "transaction_id", "amount")
    leftJoin.show(10)
    println(s"Left join result count: ${leftJoin.count()}")
    println("Note: NoTransaction customer appears with null transaction")

    // --- Right Outer Join ---
    println("\n--- RIGHT JOIN: All transactions with customer info ---")
    transactionsDF
      .join(customersDF, Seq("customer_id"), "right")
      .select("customer_name", "tier", "transaction_id", "amount", "status")
      .show(10)

    // --- Full Outer Join ---
    println("\n--- FULL OUTER JOIN ---")
    customersDF
      .join(transactionsDF, Seq("customer_id"), "full")
      .select("customer_id", "customer_name", "transaction_id", "amount")
      .orderBy("customer_id")
      .show(10)

    // --- Cross Join ---
    println("\n--- CROSS JOIN (Cartesian): Tiers x Categories ---")
    val tiers = customersDF.select("tier").distinct()
    val categories = productsDF.select("category").distinct()
    tiers.crossJoin(categories).show()

    // --- Left Anti Join: Find customers with NO transactions ---
    println("\n--- LEFT ANTI JOIN: Customers without transactions ---")
    customersDF
      .join(transactionsDF, Seq("customer_id"), "left_anti")
      .show()

    // --- Left Semi Join: Find customers WHO HAVE transactions ---
    println("\n--- LEFT SEMI JOIN: Customers with at least one transaction ---")
    customersDF
      .join(transactionsDF, Seq("customer_id"), "left_semi")
      .show()

    // --- Multi-table Join ---
    println("\n--- MULTI-TABLE JOIN: Full transaction details ---")
    val fullDetails = transactionsDF
      .join(productsDF, Seq("product_id"), "inner")
      .join(customersDF, Seq("customer_id"), "inner")
      .select(
        col("transaction_id"),
        col("customer_name"),
        col("tier"),
        col("product_name"),
        col("category"),
        col("amount"),
        col("status")
      )
      .orderBy(col("amount").desc)
    fullDetails.show(10)

    // --- Self Join: Find employees in same department (simulated) ---
    println("\n--- Revenue by Customer Tier ---")
    transactionsDF
      .join(customersDF, Seq("customer_id"), "inner")
      .groupBy("tier")
      .agg(
        countDistinct("customer_id").as("unique_customers"),
        count("transaction_id").as("total_transactions"),
        round(sum("amount"), 2).as("total_revenue"),
        round(avg("amount"), 2).as("avg_order_value")
      )
      .show()

    println("\n✓ Join Examples complete!")
  }
}

