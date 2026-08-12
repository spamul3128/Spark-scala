package com.sparklearn.breeze

import breeze.linalg._
import breeze.numerics._
import breeze.stats._

/**
 * ============================================================
 *  BREEZE MODULE 1: Linear Algebra Fundamentals
 * ============================================================
 *
 * Breeze is the foundational numerical computing library for Scala,
 * similar to NumPy for Python.
 *
 * LEARNING OBJECTIVES:
 *   1. Create and manipulate vectors and matrices
 *   2. Perform matrix arithmetic and decompositions
 *   3. Use slicing and indexing operations
 *   4. Apply element-wise functions
 */
object BreezeLinearAlgebra {
  def run(): Unit = {
    println("\n" + "=" * 60)
    println("  BREEZE: LINEAR ALGEBRA FUNDAMENTALS")
    println("=" * 60)

    // ===== VECTORS =====
    println("\n--- 1. Vector Operations ---")

    val v1 = DenseVector(1.0, 2.0, 3.0, 4.0, 5.0)
    val v2 = DenseVector(5.0, 4.0, 3.0, 2.0, 1.0)
    println(s"v1 = $v1")
    println(s"v2 = $v2")

    // Vector arithmetic
    println(s"\nv1 + v2 = ${v1 + v2}")
    println(s"v1 - v2 = ${v1 - v2}")
    println(s"v1 * 3  = ${v1 * 3.0}")

    // Element-wise operations using breeze operators
    val elemMul = v1 *:* v2
    val elemDiv = v1 /:/ v2
    println(s"v1 *:* v2 (element-wise multiply) = $elemMul")
    println(s"v1 /:/ v2 (element-wise divide)   = $elemDiv")

    // Dot product
    val dotProduct = v1 dot v2
    println(s"\nv1 · v2 (dot product) = $dotProduct")

    // Vector norms
    println(s"||v1|| (L2 norm)  = ${norm(v1)}")
    println(s"||v1||₁ (L1 norm) = ${norm(v1, 1.0)}")
    println(s"||v1||∞ (max norm) = ${max(abs(v1))}")

    // Special vectors
    val zeros = DenseVector.zeros[Double](5)
    val ones = DenseVector.ones[Double](5)
    val range = DenseVector.range(0, 10)
    val ls: DenseVector[Double] = breeze.linalg.linspace(0.0, 1.0, 5)
    println(s"\nZeros: $zeros")
    println(s"Ones:  $ones")
    println(s"Range: $range")
    println(s"Linspace: $ls")

    // Vector indexing and slicing
    println(s"\nv1(0) = ${v1(0)}")
    println(s"v1(2 to 4) = ${v1(2 to 4)}")
    println(s"v1(-1) (last) = ${v1(-1)}")

    // ===== MATRICES =====
    println("\n--- 2. Matrix Operations ---")

    val m1 = DenseMatrix(
      (1.0, 2.0, 3.0),
      (4.0, 5.0, 6.0),
      (7.0, 8.0, 9.0)
    )
    println(s"Matrix m1:\n$m1")
    println(s"Shape: ${m1.rows} x ${m1.cols}")

    val m2 = DenseMatrix(
      (9.0, 8.0, 7.0),
      (6.0, 5.0, 4.0),
      (3.0, 2.0, 1.0)
    )

    // Matrix arithmetic
    println(s"\nm1 + m2:\n${m1 + m2}")
    println(s"m1 * m2 (matrix multiply):\n${m1 * m2}")
    val elemMulM = m1 *:* m2
    println(s"m1 *:* m2 (element-wise):\n$elemMulM")

    // Transpose
    println(s"m1 transpose:\n${m1.t}")

    // Identity matrix
    val eye3 = DenseMatrix.eye[Double](3)
    println(s"Identity 3x3:\n$eye3")

    // Matrix from function
    val funcMatrix = DenseMatrix.tabulate(3, 3) { (i, j) => (i + 1) * (j + 1).toDouble }
    println(s"Multiplication table matrix:\n$funcMatrix")

    // ===== MATRIX DECOMPOSITIONS =====
    println("\n--- 3. Matrix Decompositions ---")

    val a = DenseMatrix(
      (4.0, 2.0),
      (2.0, 3.0)
    )

    // Eigenvalue decomposition
    val eigResult = eig(a)
    println(s"Matrix A:\n$a")
    println(s"Eigenvalues: ${eigResult.eigenvalues}")

    // SVD (Singular Value Decomposition)
    val svdResult = svd(a)
    println(s"\nSVD of A:")
    println(s"S: ${svdResult.S}")

    // Determinant and inverse
    println(s"\ndet(A) = ${det(a)}")
    val aInv = inv(a)
    println(s"A⁻¹:\n$aInv")

    // ===== SOLVING LINEAR SYSTEMS =====
    println("\n--- 4. Solving Linear Systems (Ax = b) ---")
    val coefficients = DenseMatrix(
      (4.0, 2.0),
      (2.0, 3.0)
    )
    val rhs = DenseVector(10.0, 11.0)
    val solution = coefficients \ rhs
    println(s"System: 4x + 2y = 10, 2x + 3y = 11")
    println(s"Solution: x = ${solution(0)}, y = ${solution(1)}")
    println(s"Verify: A*x = ${coefficients * solution}")

    // ===== SLICING AND INDEXING =====
    println("\n--- 5. Advanced Slicing ---")
    val big = DenseMatrix.tabulate(5, 5) { (i, j) => i * 5 + j + 1.0 }
    println(s"5x5 Matrix:\n$big")
    println(s"Row 1: ${big(1, ::)}")
    println(s"Col 2: ${big(::, 2)}")
    println(s"Sub-matrix (1:3, 1:3):\n${big(1 to 2, 1 to 2)}")
    println(s"Diagonal: ${diag(big)}")
    println(s"Trace: ${trace(big)}")

    println("\n✓ Breeze Linear Algebra complete!")
  }
}
