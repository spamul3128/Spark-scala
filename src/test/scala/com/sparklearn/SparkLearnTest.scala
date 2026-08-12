package com.sparklearn

import org.scalatest.funsuite.AnyFunSuite
import org.apache.spark.sql.SparkSession

class SparkLearnTest extends AnyFunSuite {

  lazy val spark: SparkSession = SparkSession.builder()
    .master("local[*]")
    .appName("SparkLearnTest")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  test("SparkSession should be created successfully") {
    assert(spark != null)
    assert(spark.version.nonEmpty)
  }

  test("RDD operations should work") {
    val sc = spark.sparkContext
    val rdd = sc.parallelize(1 to 10)
    assert(rdd.count() == 10)
    assert(rdd.sum() == 55)
  }

  test("DataFrame operations should work") {
    import spark.implicits._
    val df = Seq(
      ("Alice", 30, 90000.0),
      ("Bob", 25, 75000.0),
      ("Charlie", 35, 110000.0)
    ).toDF("name", "age", "salary")

    assert(df.count() == 3)
    assert(df.columns.length == 3)
  }

  test("SparkSQL should work") {
    import spark.implicits._
    val df = Seq(
      ("Engineering", 100000.0),
      ("Engineering", 95000.0),
      ("Sales", 80000.0)
    ).toDF("department", "salary")

    df.createOrReplaceTempView("test_employees")

    val result = spark.sql(
      "SELECT department, AVG(salary) as avg_sal FROM test_employees GROUP BY department"
    )
    assert(result.count() == 2)
  }
}

