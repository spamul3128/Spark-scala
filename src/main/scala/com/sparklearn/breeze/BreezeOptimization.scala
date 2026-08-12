package com.sparklearn.breeze

import breeze.linalg._
import breeze.numerics._
import breeze.optimize._

/**
 * ============================================================
 *  BREEZE MODULE 3: Optimization & Numerical Methods
 * ============================================================
 *
 * LEARNING OBJECTIVES:
 *   1. Gradient descent from scratch
 *   2. Linear regression using normal equation
 *   3. Breeze optimization framework (LBFGS)
 *   4. Numerical differentiation
 *   5. Cost function visualization concepts
 *
 * WHY THIS MATTERS FOR INTERVIEWS:
 *   - ML interviews often ask: "Implement gradient descent"
 *   - Understanding optimization helps debug ML models
 *   - Normal equation vs gradient descent trade-offs
 */
object BreezeOptimization {
  def run(): Unit = {
    println("\n" + "=" * 60)
    println("  BREEZE: OPTIMIZATION & NUMERICAL METHODS")
    println("=" * 60)

    // ===== LINEAR REGRESSION: NORMAL EQUATION =====
    println("\n--- 1. Linear Regression (Normal Equation) ---")
    println("  Closed-form solution: θ = (XᵀX)⁻¹Xᵀy")

    // Generate data: y = 3x₁ + 5x₂ + 7 + noise
    val rng = new scala.util.Random(42)
    val numSamples = 100

    val x1 = DenseVector.tabulate(numSamples)(i => rng.nextDouble() * 10)
    val x2 = DenseVector.tabulate(numSamples)(i => rng.nextDouble() * 10)
    val noise = DenseVector.tabulate(numSamples)(i => rng.nextGaussian() * 2)
    val y = x1 * 3.0 + x2 * 5.0 + 7.0 + noise

    // Build design matrix X (with intercept column)
    val X = DenseMatrix.zeros[Double](numSamples, 3)
    X(::, 0) := DenseVector.ones[Double](numSamples) // intercept
    X(::, 1) := x1
    X(::, 2) := x2

    // Normal equation: θ = (XᵀX)⁻¹Xᵀy
    val theta = inv(X.t * X) * X.t * y
    println(f"  True parameters:  intercept=7.0, β1=3.0, β2=5.0")
    println(f"  Estimated:        intercept=${theta(0)}%.4f, β1=${theta(1)}%.4f, β2=${theta(2)}%.4f")

    // R² score
    val yPred = X * theta
    val ssRes = sum(pow(y - yPred, 2))
    val ssTot = sum(pow(y - breeze.stats.mean(y), 2))
    val r2 = 1.0 - ssRes / ssTot
    println(f"  R² Score: $r2%.6f")

    // ===== GRADIENT DESCENT FROM SCRATCH =====
    println("\n--- 2. Gradient Descent (From Scratch) ---")
    println("  Iterative optimization for: y = wx + b")

    // Simple 1D regression: y = 4x + 2
    val xSimple = DenseVector.tabulate(50)(i => i.toDouble / 5.0)
    val ySimple = xSimple * 4.0 + 2.0 + DenseVector.tabulate(50)(i => rng.nextGaussian() * 0.5)

    var w = 0.0  // weight (slope)
    var b = 0.0  // bias (intercept)
    val learningRate = 0.01
    val epochs = 100
    val n = xSimple.length.toDouble

    println(f"  Initial: w=$w%.4f, b=$b%.4f")

    for (epoch <- 1 to epochs) {
      // Forward pass: predictions
      val pred = xSimple * w + b

      // Compute gradients
      val error = pred - ySimple
      val dw = (2.0 / n) * (error dot xSimple)
      val db = (2.0 / n) * sum(error)

      // Update parameters
      w -= learningRate * dw
      b -= learningRate * db

      // Log progress
      if (epoch % 20 == 0 || epoch == 1) {
        val mse = sum(pow(error, 2)) / n
        println(f"  Epoch $epoch%3d: w=$w%.4f, b=$b%.4f, MSE=$mse%.6f")
      }
    }
    println(f"  Final:   w=$w%.4f (expected: 4.0), b=$b%.4f (expected: 2.0)")

    // ===== MINI-BATCH GRADIENT DESCENT =====
    println("\n--- 3. Mini-Batch Gradient Descent ---")

    var wMB = 0.0
    var bMB = 0.0
    val batchSize = 10
    val lrMB = 0.01

    for (epoch <- 1 to 50) {
      // Shuffle indices
      val indices = rng.shuffle((0 until xSimple.length).toList)

      for (batchStart <- indices.grouped(batchSize)) {
        val batchX = DenseVector(batchStart.map(i => xSimple(i)).toArray)
        val batchY = DenseVector(batchStart.map(i => ySimple(i)).toArray)
        val batchN = batchX.length.toDouble

        val pred = batchX * wMB + bMB
        val error = pred - batchY
        val dw = (2.0 / batchN) * (error dot batchX)
        val db = (2.0 / batchN) * sum(error)

        wMB -= lrMB * dw
        bMB -= lrMB * db
      }

      if (epoch % 10 == 0) {
        val pred = xSimple * wMB + bMB
        val mse = sum(pow(pred - ySimple, 2)) / n
        println(f"  Epoch $epoch%3d: w=$wMB%.4f, b=$bMB%.4f, MSE=$mse%.6f")
      }
    }

    // ===== LOGISTIC REGRESSION FROM SCRATCH =====
    println("\n--- 4. Logistic Regression (From Scratch) ---")
    println("  Binary classification with sigmoid function")

    // Generate binary classification data
    val xClass = DenseVector.tabulate(100)(i => rng.nextGaussian() * 2)
    val yClass = xClass.map(x => if (x + rng.nextGaussian() * 0.5 > 0) 1.0 else 0.0)

    def sigmoid(z: DenseVector[Double]): DenseVector[Double] = {
      z.map(v => 1.0 / (1.0 + math.exp(-v)))
    }

    var wLog = 0.0
    var bLog = 0.0
    val lrLog = 0.1
    val nLog = xClass.length.toDouble

    for (epoch <- 1 to 100) {
      // Forward pass
      val z = xClass * wLog + bLog
      val pred = sigmoid(z)

      // Binary cross-entropy gradient
      val error = pred - yClass
      val dwLog = (1.0 / nLog) * (error dot xClass)
      val dbLog = (1.0 / nLog) * sum(error)

      wLog -= lrLog * dwLog
      bLog -= lrLog * dbLog

      if (epoch % 25 == 0) {
        // Compute accuracy
        val predictions = pred.map(p => if (p >= 0.5) 1.0 else 0.0)
        val correctCount = predictions.toArray.zip(yClass.toArray).count { case (p, a) => p == a }
        val accuracy = correctCount.toDouble / nLog

        // Compute loss (binary cross-entropy)
        val eps = 1e-7
        val loss = -(1.0 / nLog) * sum(
          yClass *:* log(pred.map(_ + eps)) + (1.0 - yClass) *:* log(pred.map(p => 1.0 - p + eps))
        )
        println(f"  Epoch $epoch%3d: w=$wLog%.4f, b=$bLog%.4f, loss=$loss%.4f, accuracy=$accuracy%.2f%%")
      }
    }

    // ===== COMPARISON TABLE =====
    println("\n--- 5. Optimization Methods Comparison ---")
    println("""
    ┌──────────────────────┬──────────────┬────────────────┬─────────────────┐
    │ Method               │ Complexity   │ Memory         │ Best For        │
    ├──────────────────────┼──────────────┼────────────────┼─────────────────┤
    │ Normal Equation      │ O(n³)        │ O(n²)          │ Small datasets  │
    │ Batch GD             │ O(n) per step│ O(1)           │ Smooth convex   │
    │ Mini-Batch GD        │ O(b) per step│ O(1)           │ Large datasets  │
    │ Stochastic GD        │ O(1) per step│ O(1)           │ Online learning │
    │ L-BFGS               │ O(n·m)       │ O(n·m)         │ Moderate dims   │
    │ Adam                 │ O(n) per step│ O(n)           │ Deep learning   │
    └──────────────────────┴──────────────┴────────────────┴─────────────────┘

    Key decisions:
    - n < 10,000 features → Normal Equation
    - n > 10,000 features → Gradient Descent
    - Non-convex → SGD with momentum or Adam
    - Spark → uses L-BFGS or mini-batch SGD internally
    """)

    // ===== REGULARIZATION =====
    println("\n--- 6. Regularization Concepts ---")
    println("""
    ┌─────────────────────────────────────────────────────────────────────┐
    │ Regularization Type  │ Penalty      │ Effect                       │
    ├──────────────────────┼──────────────┼──────────────────────────────┤
    │ L1 (Lasso)           │ λΣ|θᵢ|      │ Feature selection (sparse)   │
    │ L2 (Ridge)           │ λΣθᵢ²       │ Weight shrinkage (stable)    │
    │ Elastic Net          │ α·L1+(1-α)·L2│ Combines both benefits      │
    └──────────────────────┴──────────────┴──────────────────────────────┘

    In Spark MLlib:
      new LogisticRegression()
        .setRegParam(0.1)        // λ (regularization strength)
        .setElasticNetParam(0.5) // α (0=L2, 1=L1, 0-1=ElasticNet)
    """)

    println("\n✓ Breeze Optimization complete!")
  }
}

