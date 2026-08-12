package com.sparklearn.mllib

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.recommendation.ALS
import org.apache.spark.ml.evaluation.RegressionEvaluator

/**
 * ============================================================
 *  SPARK MLLIB MODULE 5: Recommendation Engine (ALS)
 * ============================================================
 *
 * CONCEPTS:
 *   1. Collaborative Filtering
 *   2. ALS algorithm
 *   3. Cold-start handling
 *   4. Top-N recommendations
 */
object MLlibRecommendation {
  def run(spark: SparkSession): Unit = {
    println("\n" + "=" * 60)
    println("  SPARK MLLIB: RECOMMENDATION ENGINE")
    println("=" * 60)

    import spark.implicits._

    // Generate movie ratings
    val ratings = Seq(
      (1, 1, 5.0), (1, 2, 4.0), (1, 3, 1.0), (1, 5, 5.0), (1, 7, 4.0),
      (2, 3, 5.0), (2, 4, 4.0), (2, 6, 5.0), (2, 1, 2.0), (2, 8, 4.0),
      (3, 1, 4.0), (3, 2, 5.0), (3, 5, 4.0), (3, 7, 5.0), (3, 9, 3.0),
      (4, 3, 4.0), (4, 4, 5.0), (4, 6, 4.0), (4, 8, 5.0), (4, 10, 3.0),
      (5, 1, 3.0), (5, 3, 3.0), (5, 5, 4.0), (5, 6, 4.0), (5, 9, 3.0),
      (6, 2, 5.0), (6, 5, 5.0), (6, 7, 4.0), (6, 9, 4.0), (6, 1, 3.0),
      (7, 4, 4.0), (7, 6, 3.0), (7, 8, 4.0), (7, 10, 5.0), (7, 3, 4.0),
      (8, 1, 5.0), (8, 2, 4.0), (8, 7, 5.0), (8, 5, 3.0), (8, 9, 4.0)
    ).toDF("userId", "movieId", "rating")

    val movies = Seq(
      (1, "The Dark Knight", "Action"), (2, "Inception", "Sci-Fi"),
      (3, "The Notebook", "Romance"), (4, "Forrest Gump", "Drama"),
      (5, "Interstellar", "Sci-Fi"), (6, "Titanic", "Romance"),
      (7, "The Matrix", "Sci-Fi"), (8, "Pride & Prejudice", "Romance"),
      (9, "Avengers", "Action"), (10, "Shawshank Redemption", "Drama")
    ).toDF("movieId", "title", "genre")

    println(s"  Ratings: ${ratings.count()}, Users: ${ratings.select("userId").distinct().count()}, Movies: ${movies.count()}")

    val Array(train, test) = ratings.randomSplit(Array(0.8, 0.2), seed = 42)

    val als = new ALS()
      .setUserCol("userId").setItemCol("movieId").setRatingCol("rating")
      .setRank(10).setMaxIter(15).setRegParam(0.1)
      .setColdStartStrategy("drop")

    val model = als.fit(train)
    val predictions = model.transform(test)

    val rmse = new RegressionEvaluator()
      .setLabelCol("rating").setPredictionCol("prediction").setMetricName("rmse")
      .evaluate(predictions)
    println(f"  RMSE: $rmse%.4f")

    // Top 3 recommendations per user
    println("\n  Top 3 recommendations per user:")
    val userRecs = model.recommendForAllUsers(3)
    userRecs.collect().foreach { row =>
      val userId = row.getInt(0)
      val recs = row.getSeq[org.apache.spark.sql.Row](1)
      val recStr = recs.map(r => f"Movie${r.getInt(0)}(${r.getFloat(1)}%.1f)").mkString(", ")
      println(f"  User $userId: $recStr")
    }

    println("\n--- Recommendation Concepts ---")
    println("""
    ┌────────────────────┬────────────────────────────────────────────────────┐
    │ Approach           │ Description                                        │
    ├────────────────────┼────────────────────────────────────────────────────┤
    │ Collaborative      │ Based on user behavior similarity                 │
    │ Content-Based      │ Based on item attributes                          │
    │ Hybrid             │ Combines both (Netflix, Amazon)                   │
    └────────────────────┴────────────────────────────────────────────────────┘

    ALS Parameters: rank (latent factors), regParam, maxIter, implicitPrefs
    """)

    println("\n✓ Recommendation Engine complete!")
  }
}

