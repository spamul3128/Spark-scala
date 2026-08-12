package com.sparklearn.mllib

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature._
import org.apache.spark.ml.clustering.{KMeans, GaussianMixture, BisectingKMeans}
import org.apache.spark.ml.evaluation.ClusteringEvaluator
import org.apache.spark.ml.Pipeline

/**
 * ============================================================
 *  SPARK MLLIB MODULE 3: Clustering & Unsupervised Learning
 * ============================================================
 *
 * ALGORITHMS:
 *   1. K-Means Clustering
 *   2. Bisecting K-Means
 *   3. Gaussian Mixture Model (GMM)
 *   4. PCA for dimensionality reduction
 *   5. Customer Segmentation use case
 *
 * EVALUATION:
 *   - Silhouette Score
 *   - Within-cluster sum of squares (WCSS)
 *   - Cluster profiles
 */
object MLlibClustering {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 60)
    println("  SPARK MLLIB: CLUSTERING & UNSUPERVISED")
    println("=" * 60)

    import spark.implicits._

    // ===== LOAD CUSTOMER DATA =====
    println("\n--- Step 1: Load Customer Churn Data ---")
    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/ml/customer_churn.csv")

    println(s"  Records: ${rawDF.count()}")
    rawDF.show(5)

    // Feature columns for clustering
    val featureCols = Array(
      "recency_days", "frequency", "monetary", "avg_order_value",
      "tenure_months", "returns_pct", "email_opens", "web_visits",
      "app_sessions", "support_tickets", "satisfaction_score"
    )

    // ===== FEATURE PREPARATION =====
    println("\n--- Step 2: Feature Preparation ---")

    val assembler = new VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("raw_features")
      .setHandleInvalid("skip")

    // Normalize features (critical for K-Means!)
    val scaler = new StandardScaler()
      .setInputCol("raw_features")
      .setOutputCol("features")
      .setWithStd(true)
      .setWithMean(true)

    val prepPipeline = new Pipeline().setStages(Array(assembler, scaler))
    val prepModel = prepPipeline.fit(rawDF)
    val preparedDF = prepModel.transform(rawDF).cache()

    println(s"  Features assembled: ${featureCols.length} columns → 1 feature vector")

    // ===== K-MEANS CLUSTERING =====
    println("\n--- Step 3: K-Means Clustering ---")
    println("  Finding optimal K using elbow method + silhouette score")

    val evaluator = new ClusteringEvaluator()
      .setFeaturesCol("features")
      .setPredictionCol("prediction")

    // Elbow method
    println("\n  K  | WCSS         | Silhouette | Assessment")
    println("  ---|--------------|------------|------------------")

    var bestK = 2
    var bestSilhouette = -1.0

    for (k <- 2 to 6) {
      val kmeans = new KMeans()
        .setK(k)
        .setFeaturesCol("features")
        .setSeed(42)
        .setMaxIter(50)

      val model = kmeans.fit(preparedDF)
      val predictions = model.transform(preparedDF)
      val silhouette = evaluator.evaluate(predictions)
      val wcss = model.summary.trainingCost

      val assessment = if (silhouette > bestSilhouette) { bestK = k; bestSilhouette = silhouette; "← best so far" } else ""
      println(f"  $k%2d | $wcss%12.2f | $silhouette%.4f    | $assessment")
    }

    // ===== BEST K-MEANS MODEL =====
    println(s"\n--- Step 4: Final K-Means (K=$bestK) ---")
    val bestKMeans = new KMeans()
      .setK(bestK)
      .setFeaturesCol("features")
      .setSeed(42)
      .setMaxIter(100)

    val kmeansModel = bestKMeans.fit(preparedDF)
    val kmPredictions = kmeansModel.transform(preparedDF)

    // Cluster profiles
    println("\n  Cluster Profiles:")
    val clusterProfiles = kmPredictions.groupBy("prediction")
      .agg(
        count("*").as("size"),
        round(avg("recency_days"), 1).as("avg_recency"),
        round(avg("frequency"), 1).as("avg_frequency"),
        round(avg("monetary"), 0).as("avg_monetary"),
        round(avg("satisfaction_score"), 1).as("avg_satisfaction"),
        round(avg("churned"), 2).as("churn_rate")
      )
      .orderBy("prediction")
    clusterProfiles.show()

    // Describe each cluster
    println("  Cluster Interpretation:")
    kmPredictions.groupBy("prediction")
      .agg(
        round(avg("recency_days"), 0).as("recency"),
        round(avg("frequency"), 0).as("freq"),
        round(avg("monetary"), 0).as("monetary"),
        round(avg("tenure_months"), 0).as("tenure"),
        round(avg("churned") * 100, 0).as("churn_pct")
      )
      .orderBy("prediction")
      .collect()
      .foreach { row =>
        val clusterId = row.getInt(0)
        val recency = row.getDouble(1)
        val freq = row.getDouble(2)
        val monetary = row.getDouble(3)
        val churnPct = row.getDouble(5)

        val label = if (recency < 20 && freq > 15) "Champions (High-value, active)"
          else if (churnPct > 50) "At Risk (High churn probability)"
          else if (monetary > 2000) "Loyal (Moderate activity, good value)"
          else "New/Casual (Low engagement)"

        println(f"    Cluster $clusterId: $label")
        println(f"      Recency: $recency%.0f days, Freq: $freq%.0f, Monetary: $$$monetary%.0f, Churn: $churnPct%.0f%%")
      }

    // ===== BISECTING K-MEANS =====
    println("\n--- Step 5: Bisecting K-Means ---")
    println("  Top-down approach: recursively splits largest cluster")

    val bkm = new BisectingKMeans()
      .setK(bestK)
      .setFeaturesCol("features")
      .setSeed(42)

    val bkmModel = bkm.fit(preparedDF)
    val bkmPredictions = bkmModel.transform(preparedDF)
    val bkmSilhouette = evaluator.evaluate(bkmPredictions)
    println(f"  Bisecting K-Means Silhouette: $bkmSilhouette%.4f")

    // ===== GAUSSIAN MIXTURE MODEL =====
    println("\n--- Step 6: Gaussian Mixture Model (GMM) ---")
    println("  Soft clustering: each point has probability of belonging to each cluster")

    val gmm = new GaussianMixture()
      .setK(bestK)
      .setFeaturesCol("features")
      .setSeed(42)

    val gmmModel = gmm.fit(preparedDF)
    val gmmPredictions = gmmModel.transform(preparedDF)
    val gmmSilhouette = evaluator.evaluate(gmmPredictions)
    println(f"  GMM Silhouette: $gmmSilhouette%.4f")

    // Show probabilities
    println("\n  Sample cluster probabilities (soft assignment):")
    gmmPredictions.select("customer_id", "prediction", "probability")
      .show(5, truncate = false)

    // ===== PCA =====
    println("\n--- Step 7: PCA (Dimensionality Reduction) ---")

    val pca = new PCA()
      .setInputCol("features")
      .setOutputCol("pca_features")
      .setK(3)

    val pcaModel = pca.fit(preparedDF)
    val pcaDF = pcaModel.transform(preparedDF)

    println(f"  Reduced ${featureCols.length} features → 3 principal components")
    println(s"  Explained variance ratio: ${pcaModel.explainedVariance.toArray.map(v => f"$v%.4f").mkString(", ")}")
    println(f"  Total variance explained: ${pcaModel.explainedVariance.toArray.sum}%.4f")

    pcaDF.select("customer_id", "pca_features").show(5, truncate = false)

    // ===== COMPARISON =====
    println("\n--- Algorithm Comparison ---")
    println(f"""
    ┌─────────────────────┬────────────┬─────────────────────────────────────────────┐
    │ Algorithm           │ Silhouette │ Notes                                       │
    ├─────────────────────┼────────────┼─────────────────────────────────────────────┤
    │ K-Means             │ $bestSilhouette%.4f     │ Standard, fast, spherical clusters          │
    │ Bisecting K-Means   │ $bkmSilhouette%.4f     │ Hierarchical, deterministic splits          │
    │ Gaussian Mixture    │ $gmmSilhouette%.4f     │ Soft assignments, probabilistic             │
    └─────────────────────┴────────────┴─────────────────────────────────────────────┘
    """)

    preparedDF.unpersist()

    println("\n✓ MLlib Clustering complete!")
  }
}

