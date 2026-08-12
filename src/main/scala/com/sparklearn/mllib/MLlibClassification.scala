package com.sparklearn.mllib

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature._
import org.apache.spark.ml.classification._
import org.apache.spark.ml.evaluation._
import org.apache.spark.ml.tuning._
import org.apache.spark.ml.{Pipeline, PipelineModel}

/**
 * ============================================================
 *  SPARK MLLIB MODULE 1: Classification Pipeline
 * ============================================================
 *
 * End-to-end classification pipeline with Spark MLlib covering:
 *   1. Data loading and exploration
 *   2. Feature engineering (StringIndexer, VectorAssembler, StandardScaler)
 *   3. Multiple classifiers (LogReg, DecisionTree, RandomForest, GBT)
 *   4. Pipeline API
 *   5. Hyperparameter tuning (CrossValidator, ParamGrid)
 *   6. Model evaluation (accuracy, AUC, F1, confusion matrix)
 *   7. Model persistence (save/load)
 *
 * DATASET: Credit Risk (predict loan default)
 */
object MLlibClassification {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 60)
    println("  SPARK MLLIB: CLASSIFICATION PIPELINE")
    println("=" * 60)

    import spark.implicits._

    // ===== STEP 1: LOAD & EXPLORE DATA =====
    println("\n--- Step 1: Load & Explore Data ---")
    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/ml/credit_risk.csv")

    println(s"  Total records: ${rawDF.count()}")
    rawDF.printSchema()
    rawDF.describe().show()

    // Class distribution
    println("  Class distribution:")
    rawDF.groupBy("defaulted").count()
      .withColumn("percentage", round(col("count") / rawDF.count() * 100, 1))
      .show()

    // ===== STEP 2: FEATURE ENGINEERING =====
    println("\n--- Step 2: Feature Engineering ---")

    // Select numeric features
    val featureCols = Array(
      "credit_score", "annual_income", "debt_ratio", "employment_years",
      "num_credit_lines", "late_payments_30d", "late_payments_60d",
      "late_payments_90d", "utilization_rate", "loan_amount", "interest_rate",
      "loan_term_months"
    )

    // Assemble features into vector
    val assembler = new VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("raw_features")
      .setHandleInvalid("skip")

    // Scale features
    val scaler = new StandardScaler()
      .setInputCol("raw_features")
      .setOutputCol("features")
      .setWithStd(true)
      .setWithMean(true)

    // ===== STEP 3: TRAIN/TEST SPLIT =====
    println("\n--- Step 3: Train/Test Split ---")
    val Array(trainDF, testDF) = rawDF.randomSplit(Array(0.8, 0.2), seed = 42)
    println(s"  Train: ${trainDF.count()}, Test: ${testDF.count()}")

    // Cache for iterative algorithms
    trainDF.cache()
    testDF.cache()

    // ===== STEP 4: LOGISTIC REGRESSION =====
    println("\n--- Step 4a: Logistic Regression ---")
    println("  Best for: Baseline, interpretable, fast training")

    val lr = new LogisticRegression()
      .setFeaturesCol("features")
      .setLabelCol("defaulted")
      .setMaxIter(100)
      .setRegParam(0.01)
      .setElasticNetParam(0.5)

    val lrPipeline = new Pipeline().setStages(Array(assembler, scaler, lr))
    val lrModel = lrPipeline.fit(trainDF)
    val lrPredictions = lrModel.transform(testDF)

    evaluateModel("Logistic Regression", lrPredictions, "defaulted")

    // Print coefficients
    val lrFitted = lrModel.stages.last.asInstanceOf[LogisticRegressionModel]
    println("\n  Top Feature Coefficients:")
    featureCols.zip(lrFitted.coefficients.toArray)
      .sortBy { case (_, coeff) => -math.abs(coeff) }
      .take(5)
      .foreach { case (name, coeff) =>
        val direction = if (coeff > 0) "↑ increases default risk" else "↓ decreases default risk"
        println(f"    $name%-20s: $coeff%+.4f $direction")
      }

    // ===== STEP 4b: DECISION TREE =====
    println("\n--- Step 4b: Decision Tree ---")
    println("  Best for: Interpretability, non-linear boundaries")

    val dt = new DecisionTreeClassifier()
      .setFeaturesCol("features")
      .setLabelCol("defaulted")
      .setMaxDepth(5)
      .setMinInstancesPerNode(5)

    val dtPipeline = new Pipeline().setStages(Array(assembler, scaler, dt))
    val dtModel = dtPipeline.fit(trainDF)
    val dtPredictions = dtModel.transform(testDF)
    evaluateModel("Decision Tree", dtPredictions, "defaulted")

    // Feature importance
    val dtFitted = dtModel.stages.last.asInstanceOf[DecisionTreeClassificationModel]
    println("\n  Feature Importance:")
    featureCols.zip(dtFitted.featureImportances.toArray)
      .filter(_._2 > 0.01)
      .sortBy(-_._2)
      .foreach { case (name, imp) =>
        val bar = "█" * (imp * 40).toInt
        println(f"    $name%-20s: $imp%.4f $bar")
      }

    // ===== STEP 4c: RANDOM FOREST =====
    println("\n--- Step 4c: Random Forest ---")
    println("  Best for: Robust predictions, handles overfitting")

    val rf = new RandomForestClassifier()
      .setFeaturesCol("features")
      .setLabelCol("defaulted")
      .setNumTrees(100)
      .setMaxDepth(8)
      .setMinInstancesPerNode(3)
      .setSeed(42)

    val rfPipeline = new Pipeline().setStages(Array(assembler, scaler, rf))
    val rfModel = rfPipeline.fit(trainDF)
    val rfPredictions = rfModel.transform(testDF)
    evaluateModel("Random Forest", rfPredictions, "defaulted")

    // ===== STEP 4d: GRADIENT BOOSTED TREES =====
    println("\n--- Step 4d: Gradient Boosted Trees ---")
    println("  Best for: Maximum accuracy, tabular data")

    val gbt = new GBTClassifier()
      .setFeaturesCol("features")
      .setLabelCol("defaulted")
      .setMaxIter(50)
      .setMaxDepth(4)
      .setStepSize(0.1)
      .setSeed(42)

    val gbtPipeline = new Pipeline().setStages(Array(assembler, scaler, gbt))
    val gbtModel = gbtPipeline.fit(trainDF)
    val gbtPredictions = gbtModel.transform(testDF)
    evaluateModel("Gradient Boosted Trees", gbtPredictions, "defaulted")

    // ===== STEP 5: HYPERPARAMETER TUNING =====
    println("\n--- Step 5: Hyperparameter Tuning (CrossValidator) ---")
    println("  Searches best parameters using k-fold cross-validation")

    val paramGrid = new ParamGridBuilder()
      .addGrid(rf.numTrees, Array(50, 100))
      .addGrid(rf.maxDepth, Array(5, 8))
      .build()

    val evaluator = new BinaryClassificationEvaluator()
      .setLabelCol("defaulted")
      .setMetricName("areaUnderROC")

    val cv = new CrossValidator()
      .setEstimator(rfPipeline)
      .setEvaluator(evaluator)
      .setEstimatorParamMaps(paramGrid)
      .setNumFolds(3)
      .setSeed(42)

    println("  Running 3-fold CV with 4 parameter combinations...")
    val cvModel = cv.fit(trainDF)
    val bestPredictions = cvModel.transform(testDF)

    println(s"  Best AUC: ${evaluator.evaluate(bestPredictions)}")
    evaluateModel("Best CV Model", bestPredictions, "defaulted")

    // ===== STEP 6: MODEL PERSISTENCE =====
    println("\n--- Step 6: Model Save/Load ---")
    println("""
    // Save model
    cvModel.bestModel.write.overwrite().save("path/to/model")

    // Load model
    val loaded = PipelineModel.load("path/to/model")
    val newPredictions = loaded.transform(newData)
    """)

    // Cleanup
    trainDF.unpersist()
    testDF.unpersist()

    println("\n✓ MLlib Classification Pipeline complete!")
  }

  private def evaluateModel(name: String, predictions: org.apache.spark.sql.DataFrame, labelCol: String): Unit = {
    import predictions.sparkSession.implicits._

    // Binary classification metrics
    val binaryEval = new BinaryClassificationEvaluator()
      .setLabelCol(labelCol)

    val auc = binaryEval.setMetricName("areaUnderROC").evaluate(predictions)
    val aupr = binaryEval.setMetricName("areaUnderPR").evaluate(predictions)

    // Accuracy
    val total = predictions.count().toDouble
    val correct = predictions.filter(col("prediction") === col(labelCol)).count()
    val accuracy = correct / total

    println(f"\n  [$name]")
    println(f"    Accuracy:  $accuracy%.4f (${(accuracy * 100)}%.1f%%)")
    println(f"    AUC-ROC:   $auc%.4f")
    println(f"    AUC-PR:    $aupr%.4f")

    // Confusion matrix
    println("    Confusion Matrix:")
    val cm = predictions.groupBy(labelCol, "prediction")
      .count()
      .orderBy(labelCol, "prediction")
    cm.show()
  }
}

