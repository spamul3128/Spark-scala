package com.sparklearn

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature._
import org.apache.spark.ml.regression.LinearRegression
import org.apache.spark.ml.classification.{LogisticRegression, RandomForestClassifier}
import org.apache.spark.ml.evaluation.{RegressionEvaluator, BinaryClassificationEvaluator}

/**
 * Lesson 8: Machine Learning Pipeline
 *
 * Demonstrates:
 * - Feature engineering with StringIndexer, VectorAssembler
 * - Linear Regression for salary prediction
 * - Logistic Regression for classification
 * - Pipeline API
 * - Model evaluation
 */
object MLPipelineExample {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 50)
    println("  LESSON 8: MACHINE LEARNING PIPELINE")
    println("=" * 50)

    import spark.implicits._

    val employeesDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/employees.csv")
      .withColumn("experience_years",
        round(datediff(current_date(), col("join_date")) / 365.25, 1))

    // ===== LINEAR REGRESSION: Predict Salary =====
    println("\n--- LINEAR REGRESSION: Predicting Salary ---")

    // Feature Engineering
    val deptIndexer = new StringIndexer()
      .setInputCol("department")
      .setOutputCol("dept_index")
      .setHandleInvalid("skip")

    val cityIndexer = new StringIndexer()
      .setInputCol("city")
      .setOutputCol("city_index")
      .setHandleInvalid("skip")

    val assembler = new VectorAssembler()
      .setInputCols(Array("age", "dept_index", "city_index", "experience_years"))
      .setOutputCol("features")

    val lr = new LinearRegression()
      .setFeaturesCol("features")
      .setLabelCol("salary")
      .setMaxIter(100)
      .setRegParam(0.1)
      .setElasticNetParam(0.8)

    // Build pipeline
    val pipeline = new Pipeline()
      .setStages(Array(deptIndexer, cityIndexer, assembler, lr))

    // Split data
    val Array(trainData, testData) = employeesDF.randomSplit(Array(0.7, 0.3), seed = 42)
    println(s"Training samples: ${trainData.count()}, Test samples: ${testData.count()}")

    // Train model
    val model = pipeline.fit(trainData)

    // Predictions
    val predictions = model.transform(testData)
    predictions.select("name", "salary", "prediction", "age", "department")
      .withColumn("prediction", round(col("prediction"), 2))
      .withColumn("error", round(col("salary") - col("prediction"), 2))
      .show(10)

    // Evaluate
    val evaluator = new RegressionEvaluator()
      .setLabelCol("salary")
      .setPredictionCol("prediction")

    val rmse = evaluator.setMetricName("rmse").evaluate(predictions)
    val r2 = evaluator.setMetricName("r2").evaluate(predictions)
    println(f"  RMSE: $rmse%.2f")
    println(f"  R²: $r2%.4f")

    // ===== CLASSIFICATION: High Earner Prediction =====
    println("\n--- CLASSIFICATION: Predict High Earners (salary > 100k) ---")

    val classificationDF = employeesDF
      .withColumn("high_earner", when(col("salary") > 100000, 1.0).otherwise(0.0))

    val classAssembler = new VectorAssembler()
      .setInputCols(Array("age", "experience_years"))
      .setOutputCol("features")

    val logReg = new LogisticRegression()
      .setFeaturesCol("features")
      .setLabelCol("high_earner")
      .setMaxIter(100)

    val classPipeline = new Pipeline()
      .setStages(Array(classAssembler, logReg))

    val Array(classTrain, classTest) = classificationDF.randomSplit(Array(0.7, 0.3), seed = 42)
    val classModel = classPipeline.fit(classTrain)
    val classPredictions = classModel.transform(classTest)

    classPredictions
      .select("name", "age", "salary", "high_earner", "prediction", "probability")
      .show(10, truncate = false)

    val classEvaluator = new BinaryClassificationEvaluator()
      .setLabelCol("high_earner")
      .setMetricName("areaUnderROC")

    val auc = classEvaluator.evaluate(classPredictions)
    println(f"  AUC-ROC: $auc%.4f")

    // ===== FEATURE IMPORTANCE (simulated) =====
    println("\n--- Feature Importance Summary ---")
    println("  Features used: age, department, city, experience_years")
    println("  Note: In production, use RandomForest .featureImportances")

    println("\n✓ ML Pipeline complete!")
  }
}

