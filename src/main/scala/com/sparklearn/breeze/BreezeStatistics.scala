package com.sparklearn.breeze

import breeze.linalg._
import breeze.numerics._
import breeze.stats._
import breeze.stats.distributions._

/**
 * ============================================================
 *  BREEZE MODULE 2: Statistics & Probability Distributions
 * ============================================================
 *
 * LEARNING OBJECTIVES:
 *   1. Descriptive statistics (mean, variance, std, percentiles)
 *   2. Probability distributions (Gaussian, Bernoulli, Poisson, etc.)
 *   3. Sampling and random number generation
 *   4. Correlation and covariance
 *   5. Normalization techniques
 */
object BreezeStatistics {
  def run(): Unit = {
    println("\n" + "=" * 60)
    println("  BREEZE: STATISTICS & PROBABILITY")
    println("=" * 60)

    implicit val randBasis: RandBasis = RandBasis.mt0

    // ===== DESCRIPTIVE STATISTICS =====
    println("\n--- 1. Descriptive Statistics ---")

    val data = DenseVector(
      23.0, 45.0, 12.0, 67.0, 34.0, 89.0, 56.0, 78.0,
      15.0, 42.0, 63.0, 28.0, 51.0, 37.0, 74.0, 19.0,
      85.0, 31.0, 59.0, 46.0
    )

    println(s"Data: ${data.toArray.take(10).mkString(", ")}...")
    println(s"Count: ${data.length}")
    println(f"Mean:   ${mean(data)}%.2f")
    println(f"Median: ${median(data)}%.2f")
    println(f"Variance: ${variance(data)}%.2f")
    println(f"Std Dev:  ${stddev(data)}%.2f")
    println(f"Min:    ${min(data)}%.2f")
    println(f"Max:    ${max(data)}%.2f")
    println(f"Range:  ${max(data) - min(data)}%.2f")
    println(f"Sum:    ${sum(data)}%.2f")

    // Manual percentile calculation
    val sorted = data.toArray.sorted
    val p25 = sorted((sorted.length * 0.25).toInt)
    val p75 = sorted((sorted.length * 0.75).toInt)
    println(f"\n25th percentile (Q1): $p25%.2f")
    println(f"75th percentile (Q3): $p75%.2f")
    println(f"IQR: ${p75 - p25}%.2f")

    // ===== PROBABILITY DISTRIBUTIONS =====
    println("\n--- 2. Probability Distributions ---")

    // Gaussian (Normal) Distribution
    println("\n  [Gaussian / Normal Distribution]")
    val gaussian = Gaussian(mu = 0.0, sigma = 1.0)
    val samples = DenseVector(gaussian.sample(1000).toArray)
    println(f"  N(0,1) - 1000 samples:")
    println(f"    Sample mean: ${mean(samples)}%.4f (expected: 0.0)")
    println(f"    Sample std:  ${stddev(samples)}%.4f (expected: 1.0)")
    println(f"    PDF at x=0:  ${gaussian.pdf(0.0)}%.4f")
    println(f"    CDF at x=0:  ${gaussian.cdf(0.0)}%.4f (expected: 0.5)")

    // Uniform Distribution
    println("\n  [Uniform Distribution]")
    val uniform = Uniform(low = 0.0, high = 1.0)
    val uSamples = DenseVector(uniform.sample(1000).toArray)
    println(f"  U(0,1) - 1000 samples:")
    println(f"    Sample mean: ${mean(uSamples)}%.4f (expected: 0.5)")

    // Bernoulli Distribution
    println("\n  [Bernoulli Distribution]")
    val bernoulli = Bernoulli(p = 0.7)
    val bSamples = (1 to 1000).map(_ => if (bernoulli.draw()) 1.0 else 0.0)
    val bMean = bSamples.sum / bSamples.length
    println(f"  Bernoulli(0.7) - 1000 trials:")
    println(f"    Success rate: $bMean%.4f (expected: 0.7)")

    // Poisson Distribution
    println("\n  [Poisson Distribution]")
    val poisson = Poisson(5.0)
    val pSamples = DenseVector(poisson.sample(1000).map(_.toDouble).toArray)
    println(f"  Poisson(λ=5) - 1000 samples:")
    println(f"    Sample mean: ${mean(pSamples)}%.4f (expected: 5.0)")
    println(f"    Sample var:  ${variance(pSamples)}%.4f (expected: 5.0)")

    // Exponential Distribution
    println("\n  [Exponential Distribution]")
    val exponential = Exponential(rate = 0.5)
    val eSamples = DenseVector(exponential.sample(1000).toArray)
    println(f"  Exp(λ=0.5) - 1000 samples:")
    println(f"    Sample mean: ${mean(eSamples)}%.4f (expected: 2.0)")

    // ===== CORRELATION =====
    println("\n--- 3. Correlation ---")

    val x = DenseVector.rangeD(0.0, 10.0, 0.1)
    val noise = DenseVector(Gaussian(0.0, 0.5).sample(x.length).toArray)
    val y = x * 2.0 + noise + 3.0

    val xMean = mean(x)
    val yMean = mean(y)
    val xDev = x - xMean
    val yDev = y - yMean
    val correlation = (xDev dot yDev) / (norm(xDev) * norm(yDev))
    println(f"Pearson correlation (x, y=2x+3+noise): $correlation%.4f (expected: ~1.0)")

    val covXY = (xDev dot yDev) / (x.length - 1)
    println(f"Covariance: $covXY%.4f")

    // ===== Z-SCORE NORMALIZATION =====
    println("\n--- 4. Z-Score Normalization ---")

    val rawScores = DenseVector(65.0, 72.0, 88.0, 91.0, 55.0, 78.0, 82.0, 95.0, 60.0, 70.0)
    val mu = mean(rawScores)
    val sigma = stddev(rawScores)
    val zScores = (rawScores - mu) / sigma

    println(s"Raw scores: $rawScores")
    println(s"Z-scores:   ${zScores.map(z => f"$z%.2f").toArray.mkString(", ")}")
    println(f"Z-score mean: ${mean(zScores)}%.6f (expected: ~0)")
    println(f"Z-score std:  ${stddev(zScores)}%.6f (expected: ~1)")

    // ===== MIN-MAX NORMALIZATION =====
    println("\n--- 5. Min-Max Normalization ---")
    val minVal = min(rawScores)
    val maxVal = max(rawScores)
    val normalized = (rawScores - minVal) / (maxVal - minVal)
    println(s"Normalized [0,1]: ${normalized.map(v => f"$v%.3f").toArray.mkString(", ")}")

    // ===== CENTRAL LIMIT THEOREM DEMO =====
    println("\n--- 6. Central Limit Theorem Demo ---")
    println("  Sampling means from Uniform distribution converge to Normal")

    val sampleSizes = Seq(1, 5, 10, 30, 100)

    for (sampleSize <- sampleSizes) {
      val sampleMeans = (1 to 1000).map { _ =>
        val sampleVals = uniform.sample(sampleSize)
        sampleVals.sum / sampleVals.length
      }
      val meanOfMeans = sampleMeans.sum / sampleMeans.length
      val stdOfMeans = math.sqrt(sampleMeans.map(m => (m - meanOfMeans) * (m - meanOfMeans)).sum / (sampleMeans.length - 1))
      println(f"  n=$sampleSize%3d: mean=$meanOfMeans%.4f, std=$stdOfMeans%.4f (theory: ${1.0 / math.sqrt(12.0 * sampleSize)}%.4f)")
    }

    println("\n✓ Breeze Statistics complete!")
  }
}
