package com.sparklearn

import org.apache.spark.sql.SparkSession
import com.sparklearn.patterns._
import com.sparklearn.breeze._
import com.sparklearn.smile._
import com.sparklearn.mllib._

/**
 * Main entry point - demonstrates how to run different Spark examples.
 * Usage: Main <example-name>
 *
 * Available examples:
 *   BASICS:
 *   - basics, dataframe, sql, aggregation, join, window, etl, ml
 *
 *   INTERVIEW PATTERNS:
 *   - skew, performance, dedup, scd, analytics, schema
 *   - interview, streaming-patterns, memory, datalake
 *
 *   BREEZE (Numerical Computing):
 *   - breeze-linalg    : Linear algebra (vectors, matrices, decompositions)
 *   - breeze-stats     : Statistics & probability distributions
 *   - breeze-optim     : Optimization (gradient descent, linear regression)
 *
 *   SMILE (Machine Learning):
 *   - smile-classify   : Classification (LogReg, RF, GBM, KNN, SVM)
 *   - smile-regress    : Regression (OLS, Ridge, LASSO, RF, GBT)
 *   - smile-cluster    : Clustering (KMeans, DBSCAN, PCA)
 *
 *   SPARK MLLIB (Distributed ML):
 *   - mllib-classify   : Classification pipeline with tuning
 *   - mllib-regress    : Regression pipeline with feature engineering
 *   - mllib-cluster    : Clustering & customer segmentation
 *   - mllib-features   : Feature engineering cookbook (20+ transformers)
 *   - mllib-recommend  : Recommendation engine (ALS)
 *
 *   GROUPS:
 *   - all              : Run all basic examples
 *   - patterns         : Run all interview patterns
 *   - breeze           : Run all Breeze modules
 *   - smile            : Run all Smile modules
 *   - mllib            : Run all MLlib modules
 */
object Main {
  def main(args: Array[String]): Unit = {
    val example = if (args.length > 0) args(0) else "all"
    val dataPath = if (args.length > 1) args(1) else "/opt/spark-data"

    val needsSpark = !example.startsWith("breeze") && !example.startsWith("smile")

    val spark = if (needsSpark) {
      SparkSession.builder()
        .appName("Spark-Scala-Learning")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    } else null

    println(s"\n${"=" * 60}")
    println(s"  Spark Scala Learning - Running: $example")
    if (spark != null) println(s"  Spark Version: ${spark.version}")
    println(s"${"=" * 60}\n")

    try {
      example match {
        // Basic lessons
        case "basics"      => RDDBasics.run(spark)
        case "dataframe"   => DataFrameOps.run(spark, dataPath)
        case "sql"         => SparkSQLExamples.run(spark, dataPath)
        case "aggregation" => AggregationExamples.run(spark, dataPath)
        case "join"        => JoinExamples.run(spark, dataPath)
        case "window"      => WindowFunctions.run(spark, dataPath)
        case "etl"         => ETLPipeline.run(spark, dataPath)
        case "ml"          => MLPipelineExample.run(spark, dataPath)

        // Interview patterns
        case "skew"        => DataSkewHandling.run(spark)
        case "performance" => PerformanceOptimization.run(spark, dataPath)
        case "dedup"       => DeduplicationPatterns.run(spark)
        case "scd"         => SlowlyChangingDimensions.run(spark)
        case "analytics"   => AdvancedAnalytics.run(spark)
        case "schema"      => SchemaEvolution.run(spark)
        case "interview"   => InterviewQuestions.run(spark)
        case "streaming-patterns" => StreamingPatterns.run(spark)
        case "memory"      => MemoryAndTuning.run(spark)
        case "datalake"    => DataLakePatterns.run(spark)

        // Breeze modules (no Spark needed)
        case "breeze-linalg" => BreezeLinearAlgebra.run()
        case "breeze-stats"  => BreezeStatistics.run()
        case "breeze-optim"  => BreezeOptimization.run()

        // Smile modules (no Spark needed)
        case "smile-classify" => SmileClassification.run()
        case "smile-regress"  => SmileRegression.run()
        case "smile-cluster"  => SmileClustering.run()

        // Spark MLlib modules
        case "mllib-classify"  => MLlibClassification.run(spark, dataPath)
        case "mllib-regress"   => MLlibRegression.run(spark, dataPath)
        case "mllib-cluster"   => MLlibClustering.run(spark, dataPath)
        case "mllib-features"  => MLlibFeatureEngineering.run(spark, dataPath)
        case "mllib-recommend" => MLlibRecommendation.run(spark)

        // Run groups
        case "all" =>
          RDDBasics.run(spark)
          DataFrameOps.run(spark, dataPath)
          SparkSQLExamples.run(spark, dataPath)
          AggregationExamples.run(spark, dataPath)
          JoinExamples.run(spark, dataPath)
          WindowFunctions.run(spark, dataPath)
          ETLPipeline.run(spark, dataPath)
          MLPipelineExample.run(spark, dataPath)

        case "patterns" =>
          DataSkewHandling.run(spark)
          DeduplicationPatterns.run(spark)
          SlowlyChangingDimensions.run(spark)
          AdvancedAnalytics.run(spark)
          SchemaEvolution.run(spark)
          InterviewQuestions.run(spark)
          StreamingPatterns.run(spark)
          MemoryAndTuning.run(spark)
          DataLakePatterns.run(spark)
          PerformanceOptimization.run(spark, dataPath)

        case "breeze" =>
          BreezeLinearAlgebra.run()
          BreezeStatistics.run()
          BreezeOptimization.run()

        case "smile" =>
          SmileClassification.run()
          SmileRegression.run()
          SmileClustering.run()

        case "mllib" =>
          MLlibClassification.run(spark, dataPath)
          MLlibRegression.run(spark, dataPath)
          MLlibClustering.run(spark, dataPath)
          MLlibFeatureEngineering.run(spark, dataPath)
          MLlibRecommendation.run(spark)

        case _ =>
          println(s"Unknown example: $example")
          println("\nAvailable commands:")
          println("  Basics:   basics, dataframe, sql, aggregation, join, window, etl, ml")
          println("  Patterns: skew, performance, dedup, scd, analytics, schema, interview, streaming-patterns, memory, datalake")
          println("  Breeze:   breeze-linalg, breeze-stats, breeze-optim")
          println("  Smile:    smile-classify, smile-regress, smile-cluster")
          println("  MLlib:    mllib-classify, mllib-regress, mllib-cluster, mllib-features, mllib-recommend")
          println("  Groups:   all, patterns, breeze, smile, mllib")
      }
    } finally {
      if (spark != null) spark.stop()
    }
  }
}
