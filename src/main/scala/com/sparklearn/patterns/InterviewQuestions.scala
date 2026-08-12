package com.sparklearn.patterns

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * Interview Pattern: Common Interview Questions Solved
 *
 * Direct answers to frequently asked Spark interview coding problems.
 */
object InterviewQuestions {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 60)
    println("  PATTERN: COMMON INTERVIEW QUESTIONS")
    println("=" * 60)

    import spark.implicits._

    // ===== Q1: Find second highest salary per department =====
    println("\n--- Q1: Second Highest Salary per Department ---")

    val employees = Seq(
      ("Engineering", "Alice", 120000),
      ("Engineering", "Bob", 110000),
      ("Engineering", "Charlie", 105000),
      ("Sales", "Diana", 95000),
      ("Sales", "Eve", 92000),
      ("Sales", "Frank", 88000),
      ("Marketing", "Grace", 85000),
      ("Marketing", "Henry", 82000)
    ).toDF("department", "name", "salary")

    val window = Window.partitionBy("department").orderBy(col("salary").desc)

    employees
      .withColumn("rank", dense_rank().over(window))
      .filter(col("rank") === 2)
      .select("department", "name", "salary")
      .show()

    // ===== Q2: Find employees with salary > department average =====
    println("\n--- Q2: Salary Above Department Average ---")

    val deptAvgWindow = Window.partitionBy("department")
    employees
      .withColumn("dept_avg", round(avg("salary").over(deptAvgWindow), 2))
      .filter(col("salary") > col("dept_avg"))
      .select("department", "name", "salary", "dept_avg")
      .show()

    // ===== Q3: Find consecutive days a user logged in =====
    println("\n--- Q3: Maximum Consecutive Login Days ---")

    val logins = Seq(
      ("user1", "2023-01-01"), ("user1", "2023-01-02"), ("user1", "2023-01-03"),
      ("user1", "2023-01-06"), ("user1", "2023-01-07"),
      ("user2", "2023-01-01"), ("user2", "2023-01-02"),
      ("user2", "2023-01-05"), ("user2", "2023-01-06"), ("user2", "2023-01-07"), ("user2", "2023-01-08")
    ).toDF("user_id", "login_date")
      .withColumn("login_date", to_date(col("login_date")))

    val withGroups = logins
      .withColumn("rn", row_number().over(
        Window.partitionBy("user_id").orderBy("login_date")))
      .withColumn("grp", date_sub(col("login_date"), col("rn")))

    val streaks = withGroups.groupBy("user_id", "grp")
      .agg(
        count("*").as("streak_length"),
        min("login_date").as("streak_start"),
        max("login_date").as("streak_end")
      )

    val maxStreak = streaks
      .withColumn("max_streak", max("streak_length").over(Window.partitionBy("user_id")))
      .filter(col("streak_length") === col("max_streak"))
      .select("user_id", "streak_length", "streak_start", "streak_end")

    println("Longest consecutive login streaks:")
    maxStreak.show()

    // ===== Q4: Pivot: Total sales by quarter =====
    println("\n--- Q4: Pivot Table - Sales by Quarter ---")

    val sales = Seq(
      ("ProductA", "Q1", 100), ("ProductA", "Q2", 150),
      ("ProductA", "Q3", 200), ("ProductA", "Q4", 180),
      ("ProductB", "Q1", 80),  ("ProductB", "Q2", 120),
      ("ProductB", "Q3", 160), ("ProductB", "Q4", 140),
      ("ProductC", "Q1", 200), ("ProductC", "Q2", 250),
      ("ProductC", "Q3", 300), ("ProductC", "Q4", 280)
    ).toDF("product", "quarter", "revenue")

    sales.groupBy("product")
      .pivot("quarter", Seq("Q1", "Q2", "Q3", "Q4"))
      .agg(sum("revenue"))
      .show()

    // ===== Q5: Find users who purchased on consecutive months =====
    println("\n--- Q5: Users with Purchases in Consecutive Months ---")

    val purchases = Seq(
      ("u1", "2023-01"), ("u1", "2023-02"), ("u1", "2023-03"),
      ("u2", "2023-01"), ("u2", "2023-03"), ("u2", "2023-04"),
      ("u3", "2023-01"), ("u3", "2023-02"), ("u3", "2023-04"),
      ("u4", "2023-02"), ("u4", "2023-03"), ("u4", "2023-04"), ("u4", "2023-05")
    ).toDF("user_id", "purchase_month")

    val withLag = purchases
      .withColumn("prev_month", lag("purchase_month", 1).over(
        Window.partitionBy("user_id").orderBy("purchase_month")))
      .withColumn("months_diff",
        months_between(
          to_date(concat(col("purchase_month"), lit("-01"))),
          to_date(concat(col("prev_month"), lit("-01")))
        ))
      .withColumn("is_consecutive", col("months_diff") === 1)

    val consecutiveUsers = withLag
      .filter(col("is_consecutive"))
      .select("user_id")
      .distinct()

    println("Users with consecutive monthly purchases:")
    consecutiveUsers.show()

    // ===== Q6: Moving average with different window sizes =====
    println("\n--- Q6: Moving Averages (3-day, 7-day) ---")

    val dailyRevenue = (1 to 14).map { day =>
      (s"2023-01-${"%02d".format(day)}", 1000 + scala.util.Random.nextInt(500))
    }.toDF("date", "revenue")
      .withColumn("date", to_date(col("date")))

    val ma3Window = Window.orderBy("date").rowsBetween(-2, 0)
    val ma7Window = Window.orderBy("date").rowsBetween(-6, 0)

    dailyRevenue
      .withColumn("ma_3day", round(avg("revenue").over(ma3Window), 2))
      .withColumn("ma_7day", round(avg("revenue").over(ma7Window), 2))
      .show(14)

    // ===== Q7: Detect outliers using IQR method =====
    println("\n--- Q7: Outlier Detection (IQR Method) ---")

    val dataPoints = (Seq(5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 100, 200, 1) ++
      (20 to 40)).map(x => Tuple1(x.toDouble)).toDF("value")

    val stats = dataPoints.stat.approxQuantile("value", Array(0.25, 0.75), 0.01)
    val q1 = stats(0)
    val q3 = stats(1)
    val iqr = q3 - q1
    val lowerBound = q1 - 1.5 * iqr
    val upperBound = q3 + 1.5 * iqr

    println(f"Q1: $q1%.2f, Q3: $q3%.2f, IQR: $iqr%.2f")
    println(f"Lower bound: $lowerBound%.2f, Upper bound: $upperBound%.2f")

    val withOutlierFlag = dataPoints
      .withColumn("is_outlier", col("value") < lowerBound || col("value") > upperBound)

    println("Outliers found:")
    withOutlierFlag.filter(col("is_outlier")).show()

    // ===== Q8: Word frequency with stop words removal =====
    println("\n--- Q8: Word Frequency (NLP preprocessing) ---")

    val documents = Seq(
      "Apache Spark is a unified analytics engine for big data processing",
      "Spark provides an interface for programming clusters with data parallelism",
      "The Spark framework includes libraries for SQL and machine learning",
      "Spark can process data in batch and real-time streaming modes"
    ).toDF("text")

    val stopWords = Set("is", "a", "an", "the", "for", "and", "in", "with", "can", "of")

    val wordFreq = documents
      .withColumn("word", explode(split(lower(col("text")), "\\s+")))
      .filter(!col("word").isin(stopWords.toSeq: _*))
      .filter(length(col("word")) > 2)
      .groupBy("word")
      .agg(count("*").as("frequency"))
      .orderBy(col("frequency").desc)

    println("Top words (stop words removed):")
    wordFreq.show(10)

    // ===== Q9: Compute running balance =====
    println("\n--- Q9: Running Balance (Bank Account) ---")

    val transactions = Seq(
      ("2023-01-01", "deposit", 1000.0),
      ("2023-01-03", "withdrawal", 200.0),
      ("2023-01-05", "deposit", 500.0),
      ("2023-01-07", "withdrawal", 300.0),
      ("2023-01-10", "withdrawal", 150.0),
      ("2023-01-12", "deposit", 800.0),
      ("2023-01-15", "withdrawal", 600.0)
    ).toDF("date", "type", "amount")
      .withColumn("date", to_date(col("date")))
      .withColumn("signed_amount",
        when(col("type") === "deposit", col("amount"))
          .otherwise(-col("amount")))

    val runningWindow = Window.orderBy("date")
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    transactions
      .withColumn("balance", sum("signed_amount").over(runningWindow))
      .select("date", "type", "amount", "balance")
      .show()

    // ===== Q10: Find mutual friends =====
    println("\n--- Q10: Mutual Friends ---")

    val friendships = Seq(
      ("Alice", "Bob"), ("Alice", "Charlie"), ("Alice", "Diana"),
      ("Bob", "Charlie"), ("Bob", "Eve"),
      ("Charlie", "Diana"), ("Charlie", "Eve"),
      ("Diana", "Eve")
    ).toDF("person1", "person2")

    // Make bidirectional
    val bidirectional = friendships
      .union(friendships.select(col("person2").as("person1"), col("person1").as("person2")))

    // Find mutual friends between Alice and Bob
    val aliceFriends = bidirectional.filter(col("person1") === "Alice")
      .select(col("person2").as("friend"))
    val bobFriends = bidirectional.filter(col("person1") === "Bob")
      .select(col("person2").as("friend"))

    val mutualFriends = aliceFriends.intersect(bobFriends)
    println("Mutual friends of Alice and Bob:")
    mutualFriends.show()

    println("\n✓ Interview Questions complete!")
  }
}

