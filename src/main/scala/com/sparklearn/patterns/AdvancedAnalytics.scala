package com.sparklearn.patterns

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Dataset, Row}

/**
 * Interview Pattern: Advanced Aggregation & Analytics
 *
 * Covers: Sessionization, Funnel Analysis, Retention,
 * Gap Detection, Running Totals, Top-N per Group
 */
object AdvancedAnalytics {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 60)
    println("  PATTERN: ADVANCED ANALYTICS")
    println("=" * 60)

    import spark.implicits._

    // ===== SESSIONIZATION =====
    println("\n--- 1. SESSIONIZATION (Click-stream analysis) ---")
    println("Group events into sessions based on 30-min inactivity gap")

    val clickStream = Seq(
      ("user1", "2023-01-01 10:00:00", "/home"),
      ("user1", "2023-01-01 10:05:00", "/products"),
      ("user1", "2023-01-01 10:08:00", "/products/1"),
      ("user1", "2023-01-01 10:45:00", "/cart"),       // 37 min gap -> new session
      ("user1", "2023-01-01 10:46:00", "/checkout"),
      ("user2", "2023-01-01 11:00:00", "/home"),
      ("user2", "2023-01-01 11:02:00", "/search"),
      ("user2", "2023-01-01 12:00:00", "/home"),       // 58 min gap -> new session
      ("user2", "2023-01-01 12:03:00", "/products")
    ).toDF("user_id", "event_time", "page")
      .withColumn("event_time", to_timestamp(col("event_time")))

    val SESSION_TIMEOUT = 30 * 60 // 30 minutes in seconds

    val withLag = clickStream
      .withColumn("prev_time",
        lag("event_time", 1).over(Window.partitionBy("user_id").orderBy("event_time")))
      .withColumn("time_diff_sec",
        unix_timestamp(col("event_time")) - unix_timestamp(col("prev_time")))
      .withColumn("new_session",
        when(col("time_diff_sec").isNull || col("time_diff_sec") > SESSION_TIMEOUT, 1)
          .otherwise(0))

    val sessionized = withLag
      .withColumn("session_id",
        sum("new_session").over(Window.partitionBy("user_id").orderBy("event_time")))
      .withColumn("session_key", concat(col("user_id"), lit("_session_"), col("session_id")))

    println("Sessionized events:")
    sessionized.select("user_id", "event_time", "page", "time_diff_sec", "session_key").show(false)

    // Session metrics
    val sessionMetrics = sessionized.groupBy("user_id", "session_key")
      .agg(
        count("*").as("page_views"),
        min("event_time").as("session_start"),
        max("event_time").as("session_end"),
        collect_list("page").as("pages_visited")
      )
      .withColumn("session_duration_min",
        round((unix_timestamp(col("session_end")) - unix_timestamp(col("session_start"))) / 60.0, 1))

    println("Session Metrics:")
    sessionMetrics.show(false)

    // ===== FUNNEL ANALYSIS =====
    println("\n--- 2. FUNNEL ANALYSIS ---")
    println("Track conversion through: Home → Product → Cart → Checkout")

    val pageViews = Seq(
      ("u1", "/home"), ("u1", "/products"), ("u1", "/cart"), ("u1", "/checkout"),
      ("u2", "/home"), ("u2", "/products"), ("u2", "/cart"),
      ("u3", "/home"), ("u3", "/products"),
      ("u4", "/home"),
      ("u5", "/home"), ("u5", "/products"), ("u5", "/cart"), ("u5", "/checkout"),
      ("u6", "/home"), ("u6", "/products"), ("u6", "/cart"),
      ("u7", "/home"), ("u7", "/products"),
      ("u8", "/home"), ("u8", "/products"), ("u8", "/cart"), ("u8", "/checkout"),
      ("u9", "/home"),
      ("u10", "/home"), ("u10", "/products")
    ).toDF("user_id", "page")

    val funnel = pageViews.groupBy("user_id")
      .agg(
        max(when(col("page") === "/home", 1).otherwise(0)).as("step_1_home"),
        max(when(col("page") === "/products", 1).otherwise(0)).as("step_2_product"),
        max(when(col("page") === "/cart", 1).otherwise(0)).as("step_3_cart"),
        max(when(col("page") === "/checkout", 1).otherwise(0)).as("step_4_checkout")
      )

    val funnelSummary = funnel.agg(
      sum("step_1_home").as("home"),
      sum("step_2_product").as("products"),
      sum("step_3_cart").as("cart"),
      sum("step_4_checkout").as("checkout")
    )

    println("Funnel Summary:")
    funnelSummary.show()

    val funnelRow = funnelSummary.first()
    val homeCount = funnelRow.getLong(0).toDouble
    println(f"  Home → Products: ${funnelRow.getLong(1) / homeCount * 100}%.1f%%")
    println(f"  Products → Cart: ${funnelRow.getLong(2) / funnelRow.getLong(1).toDouble * 100}%.1f%%")
    println(f"  Cart → Checkout: ${funnelRow.getLong(3) / funnelRow.getLong(2).toDouble * 100}%.1f%%")
    println(f"  Overall conversion: ${funnelRow.getLong(3) / homeCount * 100}%.1f%%")

    // ===== GAP AND ISLAND DETECTION =====
    println("\n--- 3. GAP AND ISLAND DETECTION ---")
    println("Find consecutive date ranges (islands) and gaps")

    val loginDates = Seq(
      ("user1", "2023-01-01"), ("user1", "2023-01-02"), ("user1", "2023-01-03"),
      // gap: Jan 4-5
      ("user1", "2023-01-06"), ("user1", "2023-01-07"),
      // gap: Jan 8-9
      ("user1", "2023-01-10")
    ).toDF("user_id", "login_date")
      .withColumn("login_date", to_date(col("login_date")))

    val withRowNum = loginDates
      .withColumn("rn", row_number().over(
        Window.partitionBy("user_id").orderBy("login_date")))
      .withColumn("date_minus_rn", date_sub(col("login_date"), col("rn")))

    val islands = withRowNum.groupBy("user_id", "date_minus_rn")
      .agg(
        min("login_date").as("streak_start"),
        max("login_date").as("streak_end"),
        count("*").as("streak_length")
      )
      .drop("date_minus_rn")
      .orderBy("streak_start")

    println("Login streaks (islands):")
    islands.show()

    // ===== YEAR-OVER-YEAR COMPARISON =====
    println("\n--- 4. YEAR-OVER-YEAR COMPARISON ---")

    val monthlySales = Seq(
      (2022, 1, 10000.0), (2022, 2, 12000.0), (2022, 3, 15000.0),
      (2022, 4, 13000.0), (2022, 5, 14000.0), (2022, 6, 16000.0),
      (2023, 1, 11000.0), (2023, 2, 13500.0), (2023, 3, 14000.0),
      (2023, 4, 15000.0), (2023, 5, 16000.0), (2023, 6, 18000.0)
    ).toDF("year", "month", "revenue")

    val yoyComparison = monthlySales.as("curr")
      .join(
        monthlySales.as("prev"),
        col("curr.month") === col("prev.month") &&
        col("curr.year") === col("prev.year") + 1,
        "left"
      )
      .select(
        col("curr.year"), col("curr.month"),
        col("curr.revenue").as("current_revenue"),
        col("prev.revenue").as("prev_year_revenue"),
        round((col("curr.revenue") - col("prev.revenue")) / col("prev.revenue") * 100, 1)
          .as("yoy_growth_pct")
      )
      .orderBy("year", "month")

    println("Year-over-Year Revenue Comparison:")
    yoyComparison.show()

    // ===== PERCENTILE / MEDIAN CALCULATION =====
    println("\n--- 5. PERCENTILE CALCULATION ---")

    val scores = (1 to 100).map(i => (i, scala.util.Random.nextInt(100) + 1))
      .toDF("student_id", "score")

    val percentiles = scores.agg(
      percentile_approx(col("score"), lit(0.25), lit(10000)).as("p25"),
      percentile_approx(col("score"), lit(0.50), lit(10000)).as("median"),
      percentile_approx(col("score"), lit(0.75), lit(10000)).as("p75"),
      percentile_approx(col("score"), lit(0.90), lit(10000)).as("p90"),
      percentile_approx(col("score"), lit(0.99), lit(10000)).as("p99")
    )

    println("Score Distribution:")
    percentiles.show()

    // ===== CUMULATIVE DISTRIBUTION =====
    println("\n--- 6. CUMULATIVE DISTRIBUTION ---")

    val salaries = Seq(
      60000, 65000, 70000, 75000, 80000, 85000, 90000,
      95000, 100000, 110000, 120000, 150000
    ).toDF("salary")

    val cdf = salaries
      .withColumn("cume_dist", round(cume_dist().over(Window.orderBy("salary")), 3))
      .withColumn("percent_rank", round(percent_rank().over(Window.orderBy("salary")), 3))

    println("Salary CDF:")
    cdf.show()

    println("\n✓ Advanced Analytics complete!")
  }
}

