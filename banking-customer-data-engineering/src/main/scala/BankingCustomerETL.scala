import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object BankingCustomerETL {
  private val schema = StructType(Seq(
    StructField("customer_id", LongType, nullable = false),
    StructField("customer_name", StringType, nullable = true),
    StructField("email", StringType, nullable = true),
    StructField("age", IntegerType, nullable = true),
    StructField("city", StringType, nullable = true),
    StructField("state", StringType, nullable = true),
    StructField("account_type", StringType, nullable = true),
    StructField("account_balance", DoubleType, nullable = true),
    StructField("monthly_income", DoubleType, nullable = true),
    StructField("credit_score", IntegerType, nullable = true),
    StructField("loan_balance", DoubleType, nullable = true),
    StructField("credit_limit", DoubleType, nullable = true),
    StructField("credit_card_balance", DoubleType, nullable = true),
    StructField("late_payments_12m", IntegerType, nullable = true),
    StructField("account_open_date", DateType, nullable = true),
    StructField("is_active", BooleanType, nullable = true)
  ))

  def main(args: Array[String]): Unit = {
    val inputPath = args.headOption.getOrElse("data/banking_customers.csv")
    val outputPath = args.drop(1).headOption.getOrElse("output")

    val spark = SparkSession.builder()
      .appName("Synthetic Banking Customer ETL")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      val rawDF = spark.read
        .format("csv")
        .option("header", "true")
        .option("mode", "FAILFAST")
        .schema(schema)
        .load(inputPath)

      val rawCount = rawDF.count()

      val cleanedDF = transform(rawDF).cache()
      val cleanedCount = cleanedDF.count()

      println("===== SYNTHETIC BANKING CUSTOMER QUALITY CHECK =====")
      println(s"Input rows: $rawCount")
      println(s"Clean rows: $cleanedCount")
      println(s"Rejected rows: ${rawCount - cleanedCount}")
      cleanedDF.show(12, truncate = false)

      val citySummaryDF = cleanedDF
        .groupBy("state", "city")
        .agg(
          count(lit(1)).alias("customer_count"),
          round(sum("account_balance"), 2).alias("total_account_balance"),
          round(sum("loan_balance"), 2).alias("total_loan_balance"),
          round(avg("monthly_income"), 2).alias("average_monthly_income"),
          round(avg("credit_score"), 1).alias("average_credit_score")
        )
        .orderBy(desc("total_account_balance"))

      val riskSummaryDF = cleanedDF
        .groupBy("risk_tier")
        .agg(
          count(lit(1)).alias("customer_count"),
          round(avg("credit_score"), 1).alias("average_credit_score"),
          round(avg("credit_utilization"), 4).alias("average_credit_utilization"),
          round(sum("loan_balance"), 2).alias("total_loan_balance")
        )
        .orderBy("risk_tier")

      println("===== STATE AND CITY PORTFOLIO SUMMARY =====")
      citySummaryDF.show(20, truncate = false)
      println("===== CREDIT RISK SUMMARY =====")
      riskSummaryDF.show(truncate = false)

      cleanedDF.write.mode("overwrite").parquet(s"$outputPath/cleaned_customers")
      citySummaryDF.write.mode("overwrite").parquet(s"$outputPath/city_portfolio_summary")
      riskSummaryDF.write.mode("overwrite").parquet(s"$outputPath/credit_risk_summary")

      println(s"ETL completed. Parquet outputs are under: $outputPath")
      cleanedDF.unpersist()
    } finally {
      spark.stop()
    }
  }

  private def transform(data: DataFrame): DataFrame = {
    val normalized = data
      .withColumn("customer_name", trim(col("customer_name")))
      .withColumn("email", lower(trim(col("email"))))
      .withColumn(
        "city",
        when(col("city").isNull || length(trim(col("city"))) === 0, lit("Unknown"))
          .otherwise(initcap(lower(trim(col("city")))))
      )
      .withColumn("state", upper(trim(col("state"))))
      .withColumn("account_type", initcap(lower(trim(col("account_type")))))
      .dropDuplicates("customer_id")

    normalized
      .withColumn(
        "credit_utilization",
        when(col("credit_limit") > 0, round(col("credit_card_balance") / col("credit_limit"), 4))
          .otherwise(lit(null).cast(DoubleType))
      )
      .withColumn(
        "debt_to_income_ratio",
        when(col("monthly_income") > 0, round(col("loan_balance") / (col("monthly_income") * 12.0), 4))
          .otherwise(lit(null).cast(DoubleType))
      )
      .withColumn(
        "risk_tier",
        when(col("credit_score").isNull, lit("Unknown"))
          .when((col("credit_score") < 580) || (col("late_payments_12m") >= 6), lit("High"))
          .when((col("credit_score") < 670) || (col("late_payments_12m") >= 3), lit("Medium"))
          .otherwise(lit("Low"))
      )
      .filter(
        col("customer_id").isNotNull &&
          col("customer_name").isNotNull &&
          length(col("customer_name")) > 0 &&
          col("email").rlike("^[^@\\s]+@example\\.invalid$") &&
          col("age").between(18, 100) &&
          col("account_balance").isNotNull &&
          col("loan_balance").isNotNull &&
          col("credit_limit") > 0 &&
          col("credit_card_balance") >= 0 &&
          (col("credit_score").isNull || col("credit_score").between(300, 850)) &&
          col("late_payments_12m").between(0, 12) &&
          col("account_open_date").isNotNull &&
          col("is_active").isNotNull
      )
  }
}
