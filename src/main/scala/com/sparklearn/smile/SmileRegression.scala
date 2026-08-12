package com.sparklearn.smile

/**
 * ============================================================
 *  ML FROM SCRATCH MODULE 2: Regression Algorithms
 * ============================================================
 *
 * Implements regression from scratch:
 *   1. Simple Linear Regression (least squares)
 *   2. Multiple Linear Regression (normal equation)
 *   3. Ridge Regression (L2 regularization)
 *   4. K-Means Clustering
 */
object SmileRegression {
  def run(): Unit = {
    println("\n" + "=" * 60)
    println("  ML FROM SCRATCH: REGRESSION")
    println("=" * 60)

    val rng = new java.util.Random(42)

    // Generate housing data
    println("\n--- Generating Regression Dataset ---")
    val numSamples = 100

    val features = Array.tabulate(numSamples) { _ =>
      val sqFeet = 800.0 + rng.nextInt(2000)
      val bedrooms = 1.0 + rng.nextInt(5)
      val age = 1.0 + rng.nextInt(40)
      Array(sqFeet, bedrooms, age)
    }

    // True relationship: price = 100*sqft + 30000*beds - 2000*age + 50000 + noise
    val prices = features.map { f =>
      100.0 * f(0) + 30000.0 * f(1) - 2000.0 * f(2) + 50000.0 + rng.nextGaussian() * 15000
    }

    val splitIdx = (numSamples * 0.8).toInt
    val xTrain = features.take(splitIdx)
    val yTrain = prices.take(splitIdx)
    val xTest = features.drop(splitIdx)
    val yTest = prices.drop(splitIdx)

    println(s"  Train: ${xTrain.length}, Test: ${xTest.length}")
    println(s"  True: price = 100*sqft + 30000*beds - 2000*age + 50000")

    def rmse(preds: Array[Double], actual: Array[Double]): Double = {
      math.sqrt(preds.zip(actual).map { case (p, a) => (p - a) * (p - a) }.sum / actual.length)
    }

    def r2(preds: Array[Double], actual: Array[Double]): Double = {
      val meanY = actual.sum / actual.length
      val ssRes = preds.zip(actual).map { case (p, a) => (a - p) * (a - p) }.sum
      val ssTot = actual.map(a => (a - meanY) * (a - meanY)).sum
      1.0 - ssRes / ssTot
    }

    // ===== 1. SIMPLE LINEAR REGRESSION =====
    println("\n--- 1. Simple Linear Regression (sqft only) ---")
    println("""
    Formula: y = wx + b
    Closed form: w = Σ(xi-x̄)(yi-ȳ) / Σ(xi-x̄)²
                 b = ȳ - w*x̄
    """)

    val xSimple = xTrain.map(_(0)) // just square feet
    val ySimple = yTrain
    val xMean = xSimple.sum / xSimple.length
    val yMean = ySimple.sum / ySimple.length

    val numerator = xSimple.zip(ySimple).map { case (x, y) => (x - xMean) * (y - yMean) }.sum
    val denominator = xSimple.map(x => (x - xMean) * (x - xMean)).sum

    val w = numerator / denominator
    val b = yMean - w * xMean

    println(f"  Learned: price = $w%.2f * sqft + $b%.2f")
    println(f"  (Expected w ≈ 100, but influenced by omitted variables)")

    val simplePreds = xTest.map(x => w * x(0) + b)
    println(f"  RMSE: $$${rmse(simplePreds, yTest)}%.0f")
    println(f"  R²:   ${r2(simplePreds, yTest)}%.4f")

    // ===== 2. MULTIPLE LINEAR REGRESSION (Normal Equation) =====
    println("\n--- 2. Multiple Linear Regression (Normal Equation) ---")
    println("""
    Formula: y = Xθ  where θ = (X'X)⁻¹X'y
    Uses all features: sqft, bedrooms, age
    """)

    // Add intercept column
    val n = xTrain.length
    val p = 4 // features + intercept
    val X = Array.tabulate(n)(i => Array(1.0, xTrain(i)(0), xTrain(i)(1), xTrain(i)(2)))

    // Normal equation: θ = (X'X)⁻¹X'y
    // Implemented with simple matrix operations
    val XtX = Array.ofDim[Double](p, p)
    val Xty = Array.ofDim[Double](p)

    for (i <- 0 until n) {
      for (j <- 0 until p) {
        Xty(j) += X(i)(j) * yTrain(i)
        for (k <- 0 until p) {
          XtX(j)(k) += X(i)(j) * X(i)(k)
        }
      }
    }

    // Simple Gauss elimination for 4x4 system
    val theta = solveLinearSystem(XtX, Xty, p)

    println(f"  Learned coefficients:")
    println(f"    Intercept:  ${theta(0)}%10.2f (expected: ~50000)")
    println(f"    Sqft:       ${theta(1)}%10.2f (expected: ~100)")
    println(f"    Bedrooms:   ${theta(2)}%10.2f (expected: ~30000)")
    println(f"    Age:        ${theta(3)}%10.2f (expected: ~-2000)")

    val multiPreds = xTest.map { x =>
      theta(0) + theta(1) * x(0) + theta(2) * x(1) + theta(3) * x(2)
    }
    println(f"\n  RMSE: $$${rmse(multiPreds, yTest)}%.0f")
    println(f"  R²:   ${r2(multiPreds, yTest)}%.4f")

    // ===== 3. RIDGE REGRESSION =====
    println("\n--- 3. Ridge Regression (L2 Regularization) ---")
    println("""
    Formula: θ = (X'X + λI)⁻¹X'y
    Adds λ to diagonal → prevents overfitting, handles multicollinearity
    """)

    val lambda = 1000.0 // regularization strength
    val XtX_ridge = XtX.map(_.clone())
    for (j <- 1 until p) { // don't regularize intercept
      XtX_ridge(j)(j) += lambda
    }
    val thetaRidge = solveLinearSystem(XtX_ridge, Xty.clone(), p)

    println(f"  λ=$lambda%.0f")
    println(f"    Intercept:  ${thetaRidge(0)}%10.2f")
    println(f"    Sqft:       ${thetaRidge(1)}%10.2f")
    println(f"    Bedrooms:   ${thetaRidge(2)}%10.2f")
    println(f"    Age:        ${thetaRidge(3)}%10.2f")

    val ridgePreds = xTest.map { x =>
      thetaRidge(0) + thetaRidge(1) * x(0) + thetaRidge(2) * x(1) + thetaRidge(3) * x(2)
    }
    println(f"\n  RMSE: $$${rmse(ridgePreds, yTest)}%.0f")
    println(f"  R²:   ${r2(ridgePreds, yTest)}%.4f")

    // ===== COMPARISON =====
    println("\n--- Model Comparison ---")
    println(f"    Simple LR (1 feature):  RMSE=$$${rmse(simplePreds, yTest)}%8.0f  R²=${r2(simplePreds, yTest)}%.4f")
    println(f"    Multiple LR (3 feats):  RMSE=$$${rmse(multiPreds, yTest)}%8.0f  R²=${r2(multiPreds, yTest)}%.4f")
    println(f"    Ridge (λ=1000):         RMSE=$$${rmse(ridgePreds, yTest)}%8.0f  R²=${r2(ridgePreds, yTest)}%.4f")

    println("\n✓ ML From Scratch Regression complete!")
  }

  /** Solve Ax = b using Gaussian elimination with partial pivoting */
  private def solveLinearSystem(A: Array[Array[Double]], b: Array[Double], n: Int): Array[Double] = {
    val augmented = Array.tabulate(n)(i => A(i) :+ b(i))

    for (col <- 0 until n) {
      // Partial pivoting
      val maxRow = (col until n).maxBy(i => math.abs(augmented(i)(col)))
      val temp = augmented(col); augmented(col) = augmented(maxRow); augmented(maxRow) = temp

      // Eliminate below
      for (row <- col + 1 until n) {
        val factor = augmented(row)(col) / augmented(col)(col)
        for (j <- col until n + 1) {
          augmented(row)(j) -= factor * augmented(col)(j)
        }
      }
    }

    // Back substitution
    val x = Array.ofDim[Double](n)
    for (i <- n - 1 to 0 by -1) {
      x(i) = augmented(i)(n)
      for (j <- i + 1 until n) {
        x(i) -= augmented(i)(j) * x(j)
      }
      x(i) /= augmented(i)(i)
    }
    x
  }
}
