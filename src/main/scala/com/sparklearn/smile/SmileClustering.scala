package com.sparklearn.smile

/**
 * ============================================================
 *  ML FROM SCRATCH MODULE 3: Clustering (K-Means from scratch)
 * ============================================================
 *
 * Implements K-Means clustering entirely from scratch.
 * No external ML libraries - pure Scala.
 */
object SmileClustering {
  def run(): Unit = {
    println("\n" + "=" * 60)
    println("  ML FROM SCRATCH: K-MEANS CLUSTERING")
    println("=" * 60)

    val rng = new java.util.Random(42)

    // Generate 3 clusters
    println("\n--- Generating Clustered Dataset ---")
    val cluster1 = Array.tabulate(50)(_ =>
      Array(2.0 + rng.nextGaussian() * 0.5, 2.0 + rng.nextGaussian() * 0.5))
    val cluster2 = Array.tabulate(50)(_ =>
      Array(7.0 + rng.nextGaussian() * 0.8, 7.0 + rng.nextGaussian() * 0.8))
    val cluster3 = Array.tabulate(50)(_ =>
      Array(2.0 + rng.nextGaussian() * 0.6, 8.0 + rng.nextGaussian() * 0.6))

    val data = cluster1 ++ cluster2 ++ cluster3
    println(s"  Total samples: ${data.length}")
    println(s"  True cluster centers: (2,2), (7,7), (2,8)")

    // ===== K-MEANS FROM SCRATCH =====
    println("\n--- K-Means Algorithm (from scratch) ---")
    println("""
    Algorithm:
    1. Initialize K centroids randomly
    2. REPEAT until convergence:
       a. ASSIGN each point to nearest centroid
       b. UPDATE centroids = mean of assigned points
    3. Converges when assignments don't change
    """)

    def euclidean(a: Array[Double], b: Array[Double]): Double =
      math.sqrt(a.zip(b).map { case (x, y) => (x - y) * (x - y) }.sum)

    def kMeans(data: Array[Array[Double]], k: Int, maxIter: Int = 100): (Array[Array[Double]], Array[Int]) = {
      val n = data.length
      val dims = data(0).length

      // Initialize centroids randomly (K-Means++)
      val centroids = Array.ofDim[Double](k, dims)
      // Pick first centroid randomly
      val first = rng.nextInt(n)
      centroids(0) = data(first).clone()

      // Pick remaining with probability proportional to distance²
      for (c <- 1 until k) {
        val distances = data.map { point =>
          (0 until c).map(i => euclidean(point, centroids(i))).min
        }
        val totalDist = distances.map(d => d * d).sum
        var r = rng.nextDouble() * totalDist
        var idx = 0
        while (r > 0 && idx < n - 1) {
          r -= distances(idx) * distances(idx)
          if (r > 0) idx += 1
        }
        centroids(c) = data(idx).clone()
      }

      var assignments = Array.ofDim[Int](n)
      var changed = true
      var iter = 0

      while (changed && iter < maxIter) {
        changed = false
        iter += 1

        // Assign each point to nearest centroid
        for (i <- 0 until n) {
          val nearest = (0 until k).minBy(c => euclidean(data(i), centroids(c)))
          if (nearest != assignments(i)) {
            assignments(i) = nearest
            changed = true
          }
        }

        // Update centroids
        for (c <- 0 until k) {
          val members = data.zip(assignments).filter(_._2 == c).map(_._1)
          if (members.nonEmpty) {
            for (d <- 0 until dims) {
              centroids(c)(d) = members.map(_(d)).sum / members.length
            }
          }
        }

        if (iter <= 5 || iter == maxIter || !changed) {
          val wcss = data.zip(assignments).map { case (point, c) =>
            euclidean(point, centroids(c))
          }.map(d => d * d).sum
          println(f"    Iteration $iter%3d: WCSS = $wcss%.2f ${if (!changed) "(converged!)" else ""}")
        }
      }

      (centroids, assignments)
    }

    val K = 3
    val (centroids, assignments) = kMeans(data, K)

    println(f"\n  Final centroids (K=$K):")
    centroids.zipWithIndex.foreach { case (c, i) =>
      println(f"    Cluster $i: (${c(0)}%.3f, ${c(1)}%.3f)")
    }

    // Cluster sizes
    val sizes = assignments.groupBy(identity).mapValues(_.length)
    println(s"  Cluster sizes: ${sizes.toSeq.sortBy(_._1).map { case (k, v) => s"C$k=$v" }.mkString(", ")}")

    // ===== ELBOW METHOD =====
    println("\n--- Elbow Method ---")
    println("  Run K-Means for different K values, plot WCSS")

    for (k <- 1 to 7) {
      val (cents, assigns) = kMeans(data, k, 50)
      val wcss = data.zip(assigns).map { case (point, c) =>
        val d = euclidean(point, cents(c)); d * d
      }.sum
      val bar = "█" * (wcss / 30).toInt
      println(f"  K=$k: WCSS=$wcss%8.1f $bar")
    }
    println("  → Elbow at K=3 (WCSS drops sharply then levels off)")

    // ===== SILHOUETTE SCORE =====
    println("\n--- Silhouette Score ---")
    println("""
    For each point:
      a(i) = avg distance to points in same cluster
      b(i) = min avg distance to points in other clusters
      s(i) = (b(i) - a(i)) / max(a(i), b(i))

    Range: [-1, 1], higher is better
    """)

    val silhouettes = data.zip(assignments).zipWithIndex.map { case ((point, cluster), idx) =>
      // a(i): avg distance to same cluster
      val sameCluster = data.zip(assignments).filter(_._2 == cluster).map(_._1).filter(_ ne point)
      val a = if (sameCluster.isEmpty) 0.0 else sameCluster.map(euclidean(point, _)).sum / sameCluster.length

      // b(i): min avg distance to other clusters
      val b = (0 until K).filter(_ != cluster).map { c =>
        val otherCluster = data.zip(assignments).filter(_._2 == c).map(_._1)
        if (otherCluster.isEmpty) Double.MaxValue
        else otherCluster.map(euclidean(point, _)).sum / otherCluster.length
      }.min

      if (math.max(a, b) == 0) 0.0 else (b - a) / math.max(a, b)
    }

    val avgSilhouette = silhouettes.sum / silhouettes.length
    println(f"  Average Silhouette Score: $avgSilhouette%.4f")
    println(f"  Per-cluster silhouette:")
    for (c <- 0 until K) {
      val clusterSils = silhouettes.zip(assignments).filter(_._2 == c).map(_._1)
      println(f"    Cluster $c: ${clusterSils.sum / clusterSils.length}%.4f (${clusterSils.length} points)")
    }

    // ===== ALGORITHM GUIDE =====
    println("\n--- Clustering Algorithm Selection Guide ---")
    println("""
    ┌────────────────────┬───────────────────────────────────────────────────┐
    │ Algorithm          │ When to Use                                       │
    ├────────────────────┼───────────────────────────────────────────────────┤
    │ K-Means            │ Known K, spherical clusters, large data           │
    │ K-Means++          │ Better initialization (what we implemented!)      │
    │ DBSCAN             │ Unknown K, arbitrary shapes, outlier detection    │
    │ Hierarchical       │ Small data, need dendrogram visualization        │
    │ Gaussian Mixture   │ Soft assignment, elliptical clusters              │
    ├────────────────────┼───────────────────────────────────────────────────┤
    │ In Spark MLlib:    │                                                   │
    │  KMeans            │ .setK(3).setMaxIter(100).setSeed(42)             │
    │  BisectingKMeans   │ .setK(3) -- hierarchical variant                 │
    │  GaussianMixture   │ .setK(3) -- soft clustering with probabilities   │
    └────────────────────┴───────────────────────────────────────────────────┘
    """)

    println("\n✓ ML From Scratch Clustering complete!")
  }
}
