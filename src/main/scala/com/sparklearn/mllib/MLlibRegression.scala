package com.sparklearn.mllib

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature._
import org.apache.spark.ml.regression._
import org.apache.spark.ml.evaluation.RegressionEvaluator
import org.apache.spark.ml.tuning._
import org.apache.spark.ml.Pipeline

/**
 * ============================================================
 *  SPARK MLLIB MODULE 2: Regression Pipeline
 * ============================================================
 *
 * End-to-end regression pipeline:
 *   1. Feature engineering with multiple transformers
 *   2. Linear Regression (with regularization)
 *   3. Decision Tree Regression
 *   4. Random Forest Regression
 *   5. Gradient Boosted Tree Regression
 *   6. Model comparison & evaluation
 *
 * DATASET: Housing Price Prediction
 */
object MLlibRegression {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 60)
    println("  SPARK MLLIB: REGRESSION PIPELINE")
    println("=" * 60)

    import spark.implicits._

    // ===== LOAD DATA =====
    println("\n--- Step 1: Load & Explore ---")
    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/ml/housing.csv")

    println(s"  Records: ${rawDF.count()}")
    rawDF.printSchema()

    // Summary statistics
    println("  Price Statistics:")
    rawDF.select(
      round(mean("price"), 0).as("mean"),
      round(stddev("price"), 0).as("stddev"),
      min("price").as("min"),
      max("price").as("max"),
      round(expr("percentile_approx(price, 0.5, 10000)"), 0).as("median")
    ).show()

    // Correlation analysis
    println("  Feature Correlations with Price:")
    val numericCols = Array("square_feet", "bedrooms", "bathrooms", "age_years",
      "garage", "pool", "neighborhood_score")
    numericCols.foreach { col_name =>
      val corr = rawDF.stat.corr(col_name, "price")
      val bar = if (corr > 0) "+" * (corr * 20).toInt else "-" * (-corr * 20).toInt
      println(f"    $col_name%-20s: $corr%+.4f $bar")
    }

    // ===== FEATURE ENGINEERING =====
    println("\n--- Step 2: Feature Engineering ---")

    // Create interaction features
    val enrichedDF = rawDF
      .withColumn("price_per_sqft", round(col("price") / col("square_feet"), 2))
      .withColumn("total_rooms", col("bedrooms") + col("bathrooms"))
      .withColumn("sqft_per_room", round(col("square_feet") / (col("bedrooms") + col("bathrooms")), 2))
      .withColumn("is_new", when(col("age_years") <= 5, 1).otherwise(0))
      .withColumn("has_amenities", when(col("pool") === 1 || col("garage") >= 2, 1).otherwise(0))

    val featureCols = Array(
      "square_feet", "bedrooms", "bathrooms", "age_years",
      "garage", "pool", "neighborhood_score",
      "total_rooms", "sqft_per_room", "is_new", "has_amenities"
    )

    val assembler = new VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("raw_features")

    val scaler = new StandardScaler()
      .setInputCol("raw_features")
      .setOutputCol("features")
      .setWithStd(true)
      .setWithMean(true)

    // ===== TRAIN/TEST SPLIT =====
    val Array(trainDF, testDF) = enrichedDF.randomSplit(Array(0.8, 0.2), seed = 42)
    trainDF.cache()
    testDF.cache()
    println(s"  Train: ${trainDF.count()}, Test: ${testDF.count()}")

    val evaluator = new RegressionEvaluator()
      .setLabelCol("price")
      .setPredictionCol("prediction")

    // ===== MODEL 1: LINEAR REGRESSION =====
    println("\n--- Model 1: Linear Regression ---")

    val lr = new LinearRegression()
      .setFeaturesCol("features")
      .setLabelCol("price")
      .setMaxIter(100)
      .setRegParam(0.1)
      .setElasticNetParam(0.5)

    val lrPipeline = new Pipeline().setStages(Array(assembler, scaler, lr))
    val lrModel = lrPipeline.fit(trainDF)
    val lrPredictions = lrModel.transform(testDF)

    evaluateRegression("Linear Regression", lrPredictions, evaluator)

    // Coefficients
    val lrFitted = lrModel.stages.last.asInstanceOf[LinearRegressionModel]
    println("\n  Coefficients:")
    featureCols.zip(lrFitted.coefficients.toArray)
      .sortBy { case (_, c) => -math.abs(c) }
      .take(5)
      .foreach { case (name, coeff) =>
        println(f"    $name%-20s: $coeff%+.2f")
      }
    println(f"    ${"intercept"}%-20s: ${lrFitted.intercept}%+.2f")

    // Training summary
    val trainingSummary = lrFitted.summary
    println(f"\n  Training R²: ${trainingSummary.r2}%.4f")
    println(f"  Training RMSE: ${trainingSummary.rootMeanSquaredError}%.2f")

    // ===== MODEL 2: DECISION TREE REGRESSION =====
    println("\n--- Model 2: Decision Tree Regression ---")

    val dt = new DecisionTreeRegressor()
      .setFeaturesCol("features")
      .setLabelCol("price")
      .setMaxDepth(8)
      .setMinInstancesPerNode(3)

    val dtPipeline = new Pipeline().setStages(Array(assembler, scaler, dt))
    val dtModel = dtPipeline.fit(trainDF)
    val dtPredictions = dtModel.transform(testDF)
    evaluateRegression("Decision Tree", dtPredictions, evaluator)

    // ===== MODEL 3: RANDOM FOREST REGRESSION =====
    println("\n--- Model 3: Random Forest Regression ---")

    val rf = new RandomForestRegressor()
      .setFeaturesCol("features")
      .setLabelCol("price")
      .setNumTrees(100)
      .setMaxDepth(8)
      .setSeed(42)

    val rfPipeline = new Pipeline().setStages(Array(assembler, scaler, rf))
    val rfModel = rfPipeline.fit(trainDF)
    val rfPredictions = rfModel.transform(testDF)
    evaluateRegression("Random Forest", rfPredictions, evaluator)

    // Feature importance
    val rfFitted = rfModel.stages.last.asInstanceOf[RandomForestRegressionModel]
    println("\n  Feature Importance (Random Forest):")
    featureCols.zip(rfFitted.featureImportances.toArray)
      .sortBy(-_._2)
      .foreach { case (name, imp) =>
        if (imp > 0.01) {
          val bar = "█" * (imp * 40).toInt
          println(f"    $name%-20s: $imp%.4f $bar")
        }
      }

    // ===== MODEL 4: GBT REGRESSION =====
    println("\n--- Model 4: Gradient Boosted Tree Regression ---")

    val gbt = new GBTRegressor()
      .setFeaturesCol("features")
      .setLabelCol("price")
      .setMaxIter(100)
      .setMaxDepth(4)
      .setStepSize(0.1)
      .setSeed(42)

    val gbtPipeline = new Pipeline().setStages(Array(assembler, scaler, gbt))
    val gbtModel = gbtPipeline.fit(trainDF)
    val gbtPredictions = gbtModel.transform(testDF)
    evaluateRegression("GBT Regression", gbtPredictions, evaluator)

    // ===== RESIDUAL ANALYSIS =====
    println("\n--- Residual Analysis (Best Model) ---")
    val bestPredictions = gbtPredictions
      .withColumn("residual", col("price") - col("prediction"))
      .withColumn("abs_residual", abs(col("residual")))
      .withColumn("pct_error", round(abs(col("residual")) / col("price") * 100, 1))

    println("  Sample predictions:")
    bestPredictions
      .select("square_feet", "bedrooms", "price", "prediction", "residual", "pct_error")
      .withColumn("prediction", round(col("prediction"), 0))
      .withColumn("residual", round(col("residual"), 0))
      .orderBy(col("abs_residual").desc)
      .show(10)

    // Residual statistics
    println("  Residual Statistics:")
    bestPredictions.select(
      round(mean("residual"), 0).as("mean_residual"),
      round(stddev("residual"), 0).as("std_residual"),
      round(mean("pct_error"), 1).as("mean_pct_error"),
      round(max("pct_error"), 1).as("max_pct_error")
    ).show()

    // Cleanup
    trainDF.unpersist()
    testDF.unpersist()

    println("\n✓ MLlib Regression Pipeline complete!")
  }

  private def evaluateRegression(name: String, predictions: org.apache.spark.sql.DataFrame,
                                  evaluator: RegressionEvaluator): Unit = {
    val rmse = evaluator.setMetricName("rmse").evaluate(predictions)
    val mae = evaluator.setMetricName("mae").evaluate(predictions)
    val r2 = evaluator.setMetricName("r2").evaluate(predictions)
    val mse = evaluator.setMetricName("mse").evaluate(predictions)

    println(f"\n  [$name]")
    println(f"    RMSE: $$$rmse%,.0f")
    println(f"    MAE:  $$$mae%,.0f")
    println(f"    MSE:  $mse%,.0f")
    println(f"    R²:   $r2%.4f")
  }
}

