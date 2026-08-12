package com.sparklearn

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * Lesson 3: Spark SQL
 *
 * Demonstrates:
 * - Creating temporary views
 * - Running SQL queries
 * - Subqueries and CTEs
 * - SQL functions
 * - Mixing DataFrame API with SQL
 */
object SparkSQLExamples {
  def run(spark: SparkSession, dataPath: String): Unit = {
    println("\n" + "=" * 50)
    println("  LESSON 3: SPARK SQL")
    println("=" * 50)

    import spark.implicits._

    // Load data
    val employeesDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/employees.csv")

    val transactionsDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/transactions.csv")

    val productsDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(s"$dataPath/products.csv")

    // Register as temp views
    employeesDF.createOrReplaceTempView("employees")
    transactionsDF.createOrReplaceTempView("transactions")
    productsDF.createOrReplaceTempView("products")

    // --- Basic SELECT ---
    println("\n--- Basic SELECT ---")
    spark.sql("""
      SELECT name, department, salary
      FROM employees
      WHERE salary > 100000
      ORDER BY salary DESC
    """).show()

    // --- Aggregation with GROUP BY ---
    println("\n--- Department Statistics ---")
    spark.sql("""
      SELECT
        department,
        COUNT(*) as employee_count,
        ROUND(AVG(salary), 2) as avg_salary,
        MIN(salary) as min_salary,
        MAX(salary) as max_salary
      FROM employees
      GROUP BY department
      ORDER BY avg_salary DESC
    """).show()

    // --- HAVING clause ---
    println("\n--- Cities with avg salary > 95000 ---")
    spark.sql("""
      SELECT
        city,
        COUNT(*) as count,
        ROUND(AVG(salary), 2) as avg_salary
      FROM employees
      GROUP BY city
      HAVING AVG(salary) > 95000
      ORDER BY avg_salary DESC
    """).show()

    // --- Subquery ---
    println("\n--- Employees earning above department average (Subquery) ---")
    spark.sql("""
      SELECT e.name, e.department, e.salary, dept_avg.avg_salary
      FROM employees e
      JOIN (
        SELECT department, AVG(salary) as avg_salary
        FROM employees
        GROUP BY department
      ) dept_avg ON e.department = dept_avg.department
      WHERE e.salary > dept_avg.avg_salary
      ORDER BY e.department, e.salary DESC
    """).show()

    // --- Common Table Expression (CTE) ---
    println("\n--- CTE: Top earner per department ---")
    spark.sql("""
      WITH ranked AS (
        SELECT
          name, department, salary,
          ROW_NUMBER() OVER (PARTITION BY department ORDER BY salary DESC) as rank
        FROM employees
      )
      SELECT name, department, salary
      FROM ranked
      WHERE rank = 1
    """).show()

    // --- JOIN with SQL ---
    println("\n--- Transaction details with product info ---")
    spark.sql("""
      SELECT
        t.transaction_id,
        p.product_name,
        p.category,
        t.amount,
        t.quantity,
        t.payment_method,
        t.status
      FROM transactions t
      JOIN products p ON t.product_id = p.product_id
      WHERE t.status = 'completed'
      ORDER BY t.amount DESC
      LIMIT 10
    """).show()

    // --- CASE WHEN ---
    println("\n--- CASE WHEN: Salary categories ---")
    spark.sql("""
      SELECT
        name, salary,
        CASE
          WHEN salary >= 120000 THEN 'Executive'
          WHEN salary >= 100000 THEN 'Senior'
          WHEN salary >= 80000 THEN 'Mid-Level'
          ELSE 'Junior'
        END as level,
        CASE
          WHEN age < 30 THEN 'Young'
          WHEN age < 40 THEN 'Mid-Career'
          ELSE 'Experienced'
        END as career_stage
      FROM employees
      ORDER BY salary DESC
    """).show(10)

    // --- Date functions in SQL ---
    println("\n--- Date Functions ---")
    spark.sql("""
      SELECT
        name,
        join_date,
        YEAR(join_date) as join_year,
        DATEDIFF(CURRENT_DATE(), join_date) as days_employed,
        ROUND(DATEDIFF(CURRENT_DATE(), join_date) / 365.25, 1) as years_employed
      FROM employees
      ORDER BY join_date
      LIMIT 5
    """).show()

    // --- Revenue analysis ---
    println("\n--- Revenue by Payment Method ---")
    spark.sql("""
      SELECT
        payment_method,
        COUNT(*) as transaction_count,
        ROUND(SUM(amount), 2) as total_revenue,
        ROUND(AVG(amount), 2) as avg_transaction
      FROM transactions
      WHERE status = 'completed'
      GROUP BY payment_method
      ORDER BY total_revenue DESC
    """).show()

    println("\n✓ Spark SQL Examples complete!")
  }
}

