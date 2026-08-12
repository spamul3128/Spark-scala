package com.sparklearn.mllib

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature._
import org.apache.spark.ml.Pipeline

/**
 * ============================================================
 *  SPARK MLLIB MODULE 4: Feature Engineering Cookbook
 * ============================================================
 *
 * Complete reference for Spark ML feature transformers:
 *
 * CATEGORICAL:
 *   1. StringIndexer / IndexToString
 *   2. OneHotEncoder
 *   3. Interaction
 *
 * NUMERICAL:
 *   4. StandardScaler (Z-score)
 *   5. MinMaxScaler (0-1)
 *   6. MaxAbsScaler
 *   7. Normalizer (L1/L2/Linf)
 *   8. Bucketizer (binning)
 *   9. QuantileDiscretizer
 *   10. PolynomialExpansion
 *
 * TEXT:
 *   11. Tokenizer / RegexTokenizer
 *   12. StopWordsRemover
 *   13. HashingTF / IDF (TF-IDF)
 *   14. Word2Vec
 *   15. CountVectorizer
 *
 * ASSEMBLY:
 *   16. VectorAssembler
 *   17. SQLTransformer
 *   18. PCA
 *   19. ChiSqSelector (feature selection)
 */
object MLlibFeatureEngineering {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 60)
    println("  SPARK MLLIB: FEATURE ENGINEERING COOKBOOK")
    println("=" * 60)

    import spark.implicits._

    // ===== 1. STRING INDEXER =====
    println("\n--- 1. StringIndexer ---")
    println("  Converts categorical strings → numeric indices (by frequency)")

    val categoryDF = Seq(
      ("Engineering", "San Francisco"),
      ("Sales", "New York"),
      ("Engineering", "Austin"),
      ("Marketing", "New York"),
      ("Sales", "Chicago"),
      ("Engineering", "San Francisco")
    ).toDF("department", "city")

    val deptIndexer = new StringIndexer()
      .setInputCol("department")
      .setOutputCol("dept_index")
      .setHandleInvalid("keep")  // "error", "skip", "keep"

    val indexed = deptIndexer.fit(categoryDF).transform(categoryDF)
    println("  Input → Output:")
    indexed.show()
    println("  Note: Most frequent label gets index 0")

    // ===== 2. ONE-HOT ENCODING =====
    println("\n--- 2. OneHotEncoder ---")
    println("  Converts index → binary vector (for algorithms that need it)")

    val encoder = new OneHotEncoder()
      .setInputCol("dept_index")
      .setOutputCol("dept_onehot")
      .setDropLast(true)

    val encoded = encoder.fit(indexed).transform(indexed)
    encoded.select("department", "dept_index", "dept_onehot").show(false)
    println("  Note: dropLast=true avoids multicollinearity (K-1 dummies for K categories)")

    // ===== 3. STANDARD SCALER =====
    println("\n--- 3. StandardScaler (Z-score normalization) ---")
    println("  Formula: z = (x - μ) / σ → mean=0, std=1")

    val numDF = Seq(
      (1000.0, 30.0), (2000.0, 45.0), (1500.0, 35.0),
      (3000.0, 50.0), (500.0, 25.0)
    ).toDF("salary", "age")

    val numAssembler = new VectorAssembler()
      .setInputCols(Array("salary", "age"))
      .setOutputCol("raw_features")

    val standardScaler = new StandardScaler()
      .setInputCol("raw_features")
      .setOutputCol("scaled_features")
      .setWithMean(true)
      .setWithStd(true)

    val scalePipeline = new Pipeline().setStages(Array(numAssembler, standardScaler))
    val scaled = scalePipeline.fit(numDF).transform(numDF)
    scaled.select("salary", "age", "scaled_features").show(false)

    // ===== 4. MIN-MAX SCALER =====
    println("\n--- 4. MinMaxScaler (scale to [0,1]) ---")
    println("  Formula: x' = (x - min) / (max - min)")

    val mmScaler = new MinMaxScaler()
      .setInputCol("raw_features")
      .setOutputCol("minmax_features")
      .setMin(0.0)
      .setMax(1.0)

    val mmPipeline = new Pipeline().setStages(Array(numAssembler, mmScaler))
    val mmScaled = mmPipeline.fit(numDF).transform(numDF)
    mmScaled.select("salary", "age", "minmax_features").show(false)

    // ===== 5. BUCKETIZER (Binning) =====
    println("\n--- 5. Bucketizer (Manual binning) ---")
    println("  Split continuous feature into discrete bins")

    val ageDF = Seq(22.0, 28.0, 35.0, 42.0, 55.0, 65.0, 18.0, 30.0).toDF("age")

    val bucketizer = new Bucketizer()
      .setInputCol("age")
      .setOutputCol("age_bucket")
      .setSplits(Array(Double.NegativeInfinity, 25, 35, 50, 65, Double.PositiveInfinity))

    val bucketed = bucketizer.transform(ageDF)
    bucketed.withColumn("bucket_label",
      when(col("age_bucket") === 0, "18-25")
        .when(col("age_bucket") === 1, "25-35")
        .when(col("age_bucket") === 2, "35-50")
        .when(col("age_bucket") === 3, "50-65")
        .otherwise("65+")
    ).show()

    // ===== 6. QUANTILE DISCRETIZER =====
    println("\n--- 6. QuantileDiscretizer (Auto binning) ---")
    println("  Automatically creates equal-frequency bins")

    val qd = new QuantileDiscretizer()
      .setInputCol("age")
      .setOutputCol("age_quantile")
      .setNumBuckets(4)

    qd.fit(ageDF).transform(ageDF).show()

    // ===== 7. POLYNOMIAL EXPANSION =====
    println("\n--- 7. PolynomialExpansion ---")
    println("  Creates polynomial features: [x,y] → [x, y, x², xy, y²]")

    val polyAssembler = new VectorAssembler()
      .setInputCols(Array("salary", "age"))
      .setOutputCol("linear_features")

    val polyExpansion = new PolynomialExpansion()
      .setInputCol("linear_features")
      .setOutputCol("poly_features")
      .setDegree(2)

    val polyPipeline = new Pipeline().setStages(Array(polyAssembler, polyExpansion))
    val polyDF = polyPipeline.fit(numDF).transform(numDF)
    polyDF.select("salary", "age", "poly_features").show(3, truncate = false)

    // ===== 8. TF-IDF (Text Processing) =====
    println("\n--- 8. TF-IDF (Text Feature Extraction) ---")
    println("  Convert text documents → numeric feature vectors")

    val textDF = Seq(
      (0, "Apache Spark is great for big data processing"),
      (1, "Machine learning with Spark MLlib is powerful"),
      (2, "Scala functional programming is elegant"),
      (3, "Big data analytics with Apache Spark and Scala")
    ).toDF("id", "text")

    val tokenizer = new RegexTokenizer()
      .setInputCol("text")
      .setOutputCol("words")
      .setPattern("\\W+")

    val stopRemover = new StopWordsRemover()
      .setInputCol("words")
      .setOutputCol("filtered_words")

    val hashingTF = new HashingTF()
      .setInputCol("filtered_words")
      .setOutputCol("raw_tf")
      .setNumFeatures(100)

    val idf = new IDF()
      .setInputCol("raw_tf")
      .setOutputCol("tfidf_features")

    val textPipeline = new Pipeline()
      .setStages(Array(tokenizer, stopRemover, hashingTF, idf))

    val textModel = textPipeline.fit(textDF)
    val tfidfResult = textModel.transform(textDF)
    tfidfResult.select("id", "filtered_words", "tfidf_features").show(false)

    // ===== 9. WORD2VEC =====
    println("\n--- 9. Word2Vec (Word Embeddings) ---")
    println("  Learn vector representation of words from context")

    val tokenizedDF = new RegexTokenizer()
      .setInputCol("text")
      .setOutputCol("tokens")
      .setPattern("\\W+")
      .transform(textDF)

    val word2Vec = new Word2Vec()
      .setInputCol("tokens")
      .setOutputCol("w2v_features")
      .setVectorSize(10)
      .setMinCount(1)
      .setSeed(42)

    val w2vModel = word2Vec.fit(tokenizedDF)
    val w2vResult = w2vModel.transform(tokenizedDF)
    w2vResult.select("id", "w2v_features").show(false)

    // Find synonyms
    println("  Words most similar to 'spark':")
    w2vModel.findSynonyms("spark", 3).show()

    // ===== 10. SQL TRANSFORMER =====
    println("\n--- 10. SQLTransformer ---")
    println("  Use SQL expressions in ML pipeline")

    val sqlTransformer = new SQLTransformer()
      .setStatement(
        """SELECT *,
          |  salary * 12 AS annual_salary,
          |  CASE WHEN age > 40 THEN 1 ELSE 0 END AS is_senior
          |FROM __THIS__""".stripMargin
      )

    sqlTransformer.transform(numDF).show()

    // ===== 11. CHI-SQ SELECTOR (Feature Selection) =====
    println("\n--- 11. ChiSqSelector (Feature Selection) ---")
    println("  Select top-K features based on Chi-Squared test")
    println("""
    val selector = new ChiSqSelector()
      .setNumTopFeatures(5)
      .setFeaturesCol("features")
      .setLabelCol("label")
      .setOutputCol("selected_features")

    // Selects top 5 most informative features
    // Useful for reducing dimensionality before training
    """)

    // ===== PIPELINE BEST PRACTICES =====
    println("\n--- Feature Engineering Best Practices ---")
    println("""
    ┌────────────────────────────────────────────────────────────────────────────┐
    │  Rule                              │ Details                               │
    ├────────────────────────────────────┼───────────────────────────────────────┤
    │  Scale before distance-based       │ K-Means, KNN, SVM need scaling       │
    │  Don't scale tree-based models     │ Trees are scale-invariant             │
    │  OneHot for linear models          │ LogReg, Linear SVM need encoding     │
    │  Label encode for trees            │ Trees handle ordinal encoding        │
    │  Remove low-variance features      │ Near-constant features add noise      │
    │  Handle missing values first       │ Impute or filter before transforms   │
    │  Use Pipeline for reproducibility  │ All transforms in one pipeline        │
    │  Fit on train, transform on test   │ Prevent data leakage!                │
    └────────────────────────────────────┴───────────────────────────────────────┘

    Common Pipeline Pattern:
    val pipeline = new Pipeline().setStages(Array(
      stringIndexer,    // 1. Encode categoricals
      oneHotEncoder,    // 2. One-hot encode
      assembler,        // 3. Assemble feature vector
      scaler,           // 4. Scale features
      featureSelector,  // 5. Select best features
      model             // 6. Train model
    ))
    """)

    println("\n✓ Feature Engineering Cookbook complete!")
  }
}

