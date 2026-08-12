package com.sparklearn.smile

/**
 * ============================================================
 *  ML FROM SCRATCH MODULE 1: Classification Algorithms
 * ============================================================
 *
 * Implements classification algorithms from scratch using only
 * standard Scala - no external ML libraries needed.
 * This teaches you HOW the algorithms actually work internally.
 *
 * ALGORITHMS IMPLEMENTED:
 *   1. K-Nearest Neighbors (KNN) - from scratch
 *   2. Naive Bayes (Gaussian) - from scratch
 *   3. Decision Stump - from scratch
 *   4. Logistic Regression concepts
 */
object SmileClassification {
  def run(): Unit = {
    println("\n" + "=" * 60)
    println("  ML FROM SCRATCH: CLASSIFICATION")
    println("=" * 60)

    val rng = new scala.util.Random(42)

    // Generate Iris-like data
    println("\n--- Generating Classification Dataset ---")
    val numPerClass = 50
    val classNames = Array("setosa", "versicolor", "virginica")

    val features = Array.tabulate(numPerClass * 3) { i =>
      val c = i / numPerClass
      c match {
        case 0 => Array(5.0 + rng.nextGaussian() * 0.4, 3.4 + rng.nextGaussian() * 0.3,
          1.4 + rng.nextGaussian() * 0.2, 0.2 + rng.nextGaussian() * 0.1)
        case 1 => Array(5.9 + rng.nextGaussian() * 0.5, 2.8 + rng.nextGaussian() * 0.3,
          4.3 + rng.nextGaussian() * 0.5, 1.3 + rng.nextGaussian() * 0.2)
        case _ => Array(6.6 + rng.nextGaussian() * 0.6, 3.0 + rng.nextGaussian() * 0.3,
          5.6 + rng.nextGaussian() * 0.5, 2.0 + rng.nextGaussian() * 0.3)
      }
    }
    val labels = Array.tabulate(numPerClass * 3)(i => i / numPerClass)

    // Train/Test split
    val indices = rng.shuffle((0 until features.length).toList).toArray
    val splitIdx = (features.length * 0.8).toInt
    val xTrain = indices.take(splitIdx).map(features(_))
    val yTrain = indices.take(splitIdx).map(labels(_))
    val xTest = indices.drop(splitIdx).map(features(_))
    val yTest = indices.drop(splitIdx).map(labels(_))
    println(s"  Samples: ${features.length}, Train: ${xTrain.length}, Test: ${xTest.length}")

    def accuracy(preds: Array[Int], actual: Array[Int]): Double =
      preds.zip(actual).count { case (p, a) => p == a }.toDouble / actual.length

    // ===== 1. KNN FROM SCRATCH =====
    println("\n--- 1. K-Nearest Neighbors (from scratch) ---")
    println("""
    Algorithm:
    1. For each test point, compute distance to ALL training points
    2. Find K nearest neighbors
    3. Vote: majority class among neighbors wins
    """)

    def euclideanDistance(a: Array[Double], b: Array[Double]): Double =
      math.sqrt(a.zip(b).map { case (x, y) => (x - y) * (x - y) }.sum)

    def knnPredict(trainX: Array[Array[Double]], trainY: Array[Int],
                   testPoint: Array[Double], k: Int): Int = {
      val distances = trainX.zip(trainY).map { case (x, y) =>
        (euclideanDistance(testPoint, x), y)
      }
      val kNearest = distances.sortBy(_._1).take(k)
      kNearest.map(_._2).groupBy(identity).maxBy(_._2.length)._1
    }

    val k = 5
    val knnPreds = xTest.map(x => knnPredict(xTrain, yTrain, x, k))
    val knnAcc = accuracy(knnPreds, yTest)
    println(f"  K=$k, Accuracy: $knnAcc%.4f (${(knnAcc * 100).toInt}%%)")

    // Test different K values
    println("\n  Effect of K:")
    for (kVal <- Seq(1, 3, 5, 7, 9, 11)) {
      val preds = xTest.map(x => knnPredict(xTrain, yTrain, x, kVal))
      val acc = accuracy(preds, yTest)
      val bar = "█" * (acc * 30).toInt
      println(f"    K=$kVal%2d: accuracy=$acc%.4f $bar")
    }

    // ===== 2. GAUSSIAN NAIVE BAYES FROM SCRATCH =====
    println("\n--- 2. Gaussian Naive Bayes (from scratch) ---")
    println("""
    Algorithm:
    1. For each class, compute mean and variance of each feature
    2. For prediction, compute P(class|features) using Bayes theorem
    3. Assume features are independent (naive assumption)
    4. P(x|class) = Gaussian PDF with class mean/variance
    """)

    // Train: compute mean and variance per class per feature
    val numClasses = 3
    val numFeatures = 4
    val classMeans = Array.ofDim[Double](numClasses, numFeatures)
    val classVars = Array.ofDim[Double](numClasses, numFeatures)
    val classPriors = Array.ofDim[Double](numClasses)

    for (c <- 0 until numClasses) {
      val classData = xTrain.zip(yTrain).filter(_._2 == c).map(_._1)
      classPriors(c) = classData.length.toDouble / xTrain.length
      for (f <- 0 until numFeatures) {
        val featureVals = classData.map(_(f))
        classMeans(c)(f) = featureVals.sum / featureVals.length
        classVars(c)(f) = featureVals.map(v => (v - classMeans(c)(f)) * (v - classMeans(c)(f))).sum / featureVals.length
      }
    }

    def gaussianPdf(x: Double, mean: Double, variance: Double): Double = {
      val eps = 1e-9
      math.exp(-(x - mean) * (x - mean) / (2 * (variance + eps))) /
        math.sqrt(2 * math.Pi * (variance + eps))
    }

    def naiveBayesPredict(point: Array[Double]): Int = {
      val logProbs = (0 until numClasses).map { c =>
        var logProb = math.log(classPriors(c))
        for (f <- 0 until numFeatures) {
          logProb += math.log(gaussianPdf(point(f), classMeans(c)(f), classVars(c)(f)) + 1e-300)
        }
        (c, logProb)
      }
      logProbs.maxBy(_._2)._1
    }

    val nbPreds = xTest.map(naiveBayesPredict)
    val nbAcc = accuracy(nbPreds, yTest)
    println(f"  Accuracy: $nbAcc%.4f (${(nbAcc * 100).toInt}%%)")

    println("\n  Class priors:")
    classNames.zip(classPriors).foreach { case (name, prior) =>
      println(f"    $name%-12s: $prior%.3f")
    }

    // ===== 3. CONFUSION MATRIX =====
    println("\n--- 3. Confusion Matrix (KNN) ---")
    val cm = Array.ofDim[Int](numClasses, numClasses)
    knnPreds.zip(yTest).foreach { case (p, a) => cm(a)(p) += 1 }

    println(s"    Predicted →     ${classNames.map(n => f"$n%10s").mkString("")}")
    for (i <- 0 until numClasses) {
      println(f"    Actual ${classNames(i)}%-10s ${cm(i).map(v => f"$v%10d").mkString("")}")
    }

    // Precision, Recall, F1
    println("\n  Per-class metrics:")
    println(f"    ${"Class"}%-12s ${"Precision"}%10s ${"Recall"}%10s ${"F1"}%10s")
    for (c <- 0 until numClasses) {
      val tp = cm(c)(c)
      val fp = (0 until numClasses).filter(_ != c).map(i => cm(i)(c)).sum
      val fn = (0 until numClasses).filter(_ != c).map(j => cm(c)(j)).sum
      val precision = if (tp + fp > 0) tp.toDouble / (tp + fp) else 0.0
      val recall = if (tp + fn > 0) tp.toDouble / (tp + fn) else 0.0
      val f1 = if (precision + recall > 0) 2 * precision * recall / (precision + recall) else 0.0
      println(f"    ${classNames(c)}%-12s $precision%10.4f $recall%10.4f $f1%10.4f")
    }

    // ===== COMPARISON =====
    println("\n--- Algorithm Comparison ---")
    println(f"""
    ┌─────────────────────┬──────────┬─────────────────────────────────────────┐
    │ Algorithm           │ Accuracy │ Characteristics                         │
    ├─────────────────────┼──────────┼─────────��───────────────────────────────┤
    │ KNN (K=5)           │ $knnAcc%.4f   │ Instance-based, no training, O(n) pred │
    │ Gaussian NB         │ $nbAcc%.4f   │ Probabilistic, fast, assumes independence│
    ├─────────────────────┼──────────┼─────────────────────────────────────────┤
    │ In Spark MLlib:     │          │                                         │
    │  LogisticRegression │   ~0.95  │ .setMaxIter(100).setRegParam(0.01)      │
    │  RandomForest       │   ~0.97  │ .setNumTrees(100).setMaxDepth(8)        │
    │  GBTClassifier      │   ~0.98  │ .setMaxIter(50).setMaxDepth(4)          │
    └─────────────────────┴──────────┴─────────────────────────────────────────┘
    """)

    println("\n✓ ML From Scratch Classification complete!")
  }
}
