package com.sparklearn

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * Lesson 7: ETL Pipeline
 *
 * Demonstrates a complete ETL (Extract, Transform, Load) pipeline:
 * - Extract: Read from multiple sources (CSV, JSON)
 * - Transform: Clean, validate, enrich, aggregate
 * - Load: Write to Parquet with partitioning
 */
object ETLPipeline {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 50)
    println("  LESSON 7: ETL PIPELINE")
    println("=" * 50)

    import spark.implicits._

    // ===== EXTRACT =====
    println("\n--- EXTRACT: Loading data from multiple sources ---")

    val transactionsDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/transactions.csv")
    println(s"Transactions loaded: ${transactionsDF.count()} rows")

    val productsDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/products.csv")
    println(s"Products loaded: ${productsDF.count()} rows")

    val webLogsDF = spark.read.json(s"$dataPath/web_logs.json")
    println(s"Web logs loaded: ${webLogsDF.count()} rows")

    // ===== TRANSFORM =====
    println("\n--- TRANSFORM: Data cleaning and enrichment ---")

    // Step 1: Clean transactions - remove cancelled, handle nulls
    println("  Step 1: Cleaning transactions...")
    val cleanedTransactions = transactionsDF
      .filter(col("status") =!= "cancelled")
      .na.fill(Map("amount" -> 0.0, "quantity" -> 0))
      .withColumn("transaction_date", to_date(col("transaction_date"), "yyyy-MM-dd"))

    println(s"  After removing cancelled: ${cleanedTransactions.count()} rows")

    // Step 2: Enrich with product details
    println("  Step 2: Enriching with product details...")
    val enrichedTransactions = cleanedTransactions
      .join(productsDF, Seq("product_id"), "left")
      .select(
        col("transaction_id"),
        col("customer_id"),
        col("product_id"),
        col("product_name"),
        col("category"),
        col("amount"),
        col("quantity"),
        col("transaction_date"),
        col("payment_method"),
        col("status"),
        col("price").as("unit_price"),
        col("supplier")
      )

    // Step 3: Add computed fields
    println("  Step 3: Adding computed fields...")
    val transformedTransactions = enrichedTransactions
      .withColumn("year", year(col("transaction_date")))
      .withColumn("month", month(col("transaction_date")))
      .withColumn("day_of_week", dayofweek(col("transaction_date")))
      .withColumn("is_weekend",
        when(dayofweek(col("transaction_date")).isin(1, 7), true).otherwise(false))
      .withColumn("discount_pct",
        round((lit(1) - col("amount") / (col("unit_price") * col("quantity"))) * 100, 2))
      .withColumn("revenue_band",
        when(col("amount") >= 300, "High")
          .when(col("amount") >= 100, "Medium")
          .otherwise("Low"))

    println("\n  Transformed transactions sample:")
    transformedTransactions.select(
      "transaction_id", "product_name", "amount", "revenue_band", "is_weekend"
    ).show(5)

    // Step 4: Build aggregated summary tables
    println("  Step 4: Building summary tables...")

    // Daily revenue summary
    val dailySummary = transformedTransactions
      .groupBy("transaction_date", "category")
      .agg(
        count("*").as("num_transactions"),
        round(sum("amount"), 2).as("daily_revenue"),
        sum("quantity").as("items_sold"),
        round(avg("amount"), 2).as("avg_order_value")
      )
      .orderBy("transaction_date", "category")

    println("\n  Daily Revenue Summary:")
    dailySummary.show(10)

    // Customer lifetime value
    val customerSummary = transformedTransactions
      .filter(col("status") === "completed")
      .groupBy("customer_id")
      .agg(
        count("*").as("total_orders"),
        round(sum("amount"), 2).as("total_spent"),
        round(avg("amount"), 2).as("avg_order_value"),
        min("transaction_date").as("first_purchase"),
        max("transaction_date").as("last_purchase"),
        countDistinct("product_id").as("unique_products")
      )
      .withColumn("customer_segment",
        when(col("total_spent") >= 500, "VIP")
          .when(col("total_spent") >= 200, "Regular")
          .otherwise("Occasional"))
      .orderBy(col("total_spent").desc)

    println("\n  Customer Summary (CLV):")
    customerSummary.show(10)

    // Step 5: Web analytics transform
    println("  Step 5: Processing web logs...")
    val webAnalytics = webLogsDF
      .withColumn("hour", hour(col("timestamp")))
      .groupBy("page", "device")
      .agg(
        count("*").as("page_views"),
        round(avg("duration_sec"), 1).as("avg_duration"),
        countDistinct("user_id").as("unique_visitors")
      )
      .orderBy(col("page_views").desc)

    println("\n  Web Analytics Summary:")
    webAnalytics.show(10)

    // ===== LOAD =====
    println("\n--- LOAD: Writing processed data ---")

    // Write enriched transactions as Parquet
    transformedTransactions
      .write
      .mode("overwrite")
      .partitionBy("year", "month")
      .parquet(s"$dataPath/output/enriched_transactions")
    println(s"  ✓ Enriched transactions → $dataPath/output/enriched_transactions")

    // Write customer summary
    customerSummary
      .write
      .mode("overwrite")
      .parquet(s"$dataPath/output/customer_summary")
    println(s"  ✓ Customer summary → $dataPath/output/customer_summary")

    // Write daily summary as CSV for reporting
    dailySummary
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(s"$dataPath/output/daily_summary")
    println(s"  ✓ Daily summary → $dataPath/output/daily_summary")

    // ===== DATA QUALITY REPORT =====
    println("\n--- DATA QUALITY REPORT ---")
    println(s"  Total transactions processed: ${transformedTransactions.count()}")
    println(s"  Completed: ${transformedTransactions.filter(col("status") === "completed").count()}")
    println(s"  Pending: ${transformedTransactions.filter(col("status") === "pending").count()}")
    println(s"  Null amounts: ${transformedTransactions.filter(col("amount").isNull).count()}")
    println(s"  Unique customers: ${transformedTransactions.select("customer_id").distinct().count()}")
    println(s"  Date range: ${transformedTransactions.select(min("transaction_date")).first().get(0)} to ${transformedTransactions.select(max("transaction_date")).first().get(0)}")

    println("\n✓ ETL Pipeline complete!")
  }
}

