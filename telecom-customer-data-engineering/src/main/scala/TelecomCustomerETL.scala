import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.slf4j.LoggerFactory

import scala.util.control.NonFatal

/** Local telecom customer ETL using Spark's DataFrame DSL. */
object TelecomCustomerETL {
  private val logger = LoggerFactory.getLogger(getClass)

  // Read as strings first so malformed numbers and dates can be counted and rejected,
  // instead of causing the CSV reader to discard their original values.
  private val sourceSchema = StructType(Seq(
    StructField("customer_id", StringType, nullable = true),
    StructField("customer_name", StringType, nullable = true),
    StructField("age", StringType, nullable = true),
    StructField("gender", StringType, nullable = true),
    StructField("city", StringType, nullable = true),
    StructField("state", StringType, nullable = true),
    StructField("plan_type", StringType, nullable = true),
    StructField("plan_amount", StringType, nullable = true),
    StructField("activation_date", StringType, nullable = true),
    StructField("last_recharge_date", StringType, nullable = true),
    StructField("data_used_gb", StringType, nullable = true),
    StructField("data_limit_gb", StringType, nullable = true),
    StructField("voice_minutes", StringType, nullable = true),
    StructField("sms_count", StringType, nullable = true),
    StructField("monthly_bill", StringType, nullable = true),
    StructField("payment_status", StringType, nullable = true),
    StructField("network_type", StringType, nullable = true),
    StructField("customer_status", StringType, nullable = true),
    StructField("complaints_count", StringType, nullable = true),
    StructField("churn", StringType, nullable = true)
  ))

  private val textColumns = Seq(
    "customer_id", "customer_name", "age", "gender", "city", "state", "plan_type",
    "plan_amount", "activation_date", "last_recharge_date", "data_used_gb", "data_limit_gb",
    "voice_minutes", "sms_count", "monthly_bill", "payment_status", "network_type",
    "customer_status", "complaints_count", "churn"
  )

  def main(args: Array[String]): Unit = {
    val inputPath = args.headOption.getOrElse("data/customers.csv")
    val outputPath = args.drop(1).headOption.getOrElse("output")

    val spark = SparkSession.builder()
      .appName("Telecom Customer Data Engineering")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.ansi.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      logger.info(s"Starting telecom ETL. inputPath=$inputPath, outputPath=$outputPath")
      val rawDF = readSource(spark, inputPath)
      val inputRecords = rawDF.count()
      logger.info("Read {} source records", Long.box(inputRecords))
      println("===== RAW TELECOM CUSTOMER RECORDS =====")
      rawDF.show(12, truncate = false)

      val nullRecords = countRowsWithNullOrBlank(rawDF)
      val typedDF = normalizeAndCast(rawDF)
      val (deduplicatedDF, duplicateRecords) = deduplicateByCustomerId(typedDF)
      val invalidRecords = deduplicatedDF.filter(not(isValidRecord())).count()
      val cleanDF = addCustomerAnalytics(deduplicatedDF.filter(isValidRecord())).cache()
      val cleanRecords = cleanDF.count()
      val rejectedRecords = inputRecords - cleanRecords

      val qualityReport = buildQualityReport(
        spark,
        inputRecords,
        duplicateRecords,
        nullRecords,
        invalidRecords,
        cleanRecords,
        rejectedRecords
      )

      println("===== DATA QUALITY REPORT =====")
      qualityReport.show(truncate = false)
      println(s"Input=$inputRecords, duplicates=$duplicateRecords, nullRows=$nullRecords, " +
        s"invalidAfterDedup=$invalidRecords, clean=$cleanRecords, rejected=$rejectedRecords")

      val totalRevenue = cleanDF.agg(sum(col("monthly_bill"))).first().get(0)
      logger.info("Total recognized monthly revenue across clean records: {}", String.valueOf(totalRevenue))
      println(s"Total clean-customer monthly revenue: $totalRevenue")

      val cityAnalytics = buildCityAnalytics(cleanDF)
      val stateRevenue = buildStateRevenue(cleanDF)
      val planAnalytics = buildPlanAnalytics(cleanDF)
      val churnAnalytics = buildChurnAnalytics(cleanDF)
      val complaintAnalytics = buildComplaintAnalytics(cleanDF)

      println("===== CITY-WISE CUSTOMER ANALYTICS =====")
      cityAnalytics.show(20, truncate = false)
      println("===== PLAN-WISE ANALYTICS =====")
      planAnalytics.show(truncate = false)
      println("===== CHURN ANALYTICS =====")
      churnAnalytics.show(truncate = false)

      writeOutputs(
        cleanDF,
        cityAnalytics,
        stateRevenue,
        planAnalytics,
        churnAnalytics,
        complaintAnalytics,
        qualityReport,
        outputPath
      )
      logger.info("Telecom ETL completed successfully. cleanRecords={}", Long.box(cleanRecords))
      println(s"ETL completed. Outputs are under: $outputPath")
      cleanDF.unpersist()
    } catch {
      case NonFatal(error) =>
        logger.error("Telecom ETL failed", error)
        throw error
    } finally {
      spark.stop()
    }
  }

  private def readSource(spark: SparkSession, inputPath: String): DataFrame = {
    spark.read
      .format("csv")
      .option("header", "true")
      .option("mode", "PERMISSIVE")
      .option("nullValue", "NULL")
      .schema(sourceSchema)
      .load(inputPath)
  }

  /** Trim every source field, canonicalize text, and parse typed values. */
  private def normalizeAndCast(raw: DataFrame): DataFrame = {
    val trimmed = textColumns.foldLeft(raw) { (frame, name) =>
      frame.withColumn(
        name,
        when(col(name).isNull || length(trim(col(name))) === 0, lit(null).cast(StringType))
          .otherwise(trim(col(name)))
      )
    }

    val typed = trimmed
      .withColumn("customer_id", col("customer_id").cast(LongType))
      .withColumn("age", col("age").cast(IntegerType))
      .withColumn("plan_amount", col("plan_amount").cast(DoubleType))
      .withColumn("data_used_gb", col("data_used_gb").cast(DoubleType))
      .withColumn("data_limit_gb", col("data_limit_gb").cast(DoubleType))
      .withColumn("voice_minutes", col("voice_minutes").cast(LongType))
      .withColumn("sms_count", col("sms_count").cast(LongType))
      .withColumn("monthly_bill", col("monthly_bill").cast(DoubleType))
      .withColumn("complaints_count", col("complaints_count").cast(IntegerType))
      .withColumn("churn", col("churn").cast(IntegerType))
      .withColumn("activation_date", to_date(col("activation_date"), "yyyy-MM-dd"))
      .withColumn("last_recharge_date", to_date(col("last_recharge_date"), "yyyy-MM-dd"))

    val standardized = typed
      .withColumn("customer_name", initcap(lower(trim(col("customer_name")))))
      .withColumn("gender", standardizeGender(col("gender")))
      .withColumn("city", standardizeCity(col("city")))
      .withColumn("state", standardizeState(col("state")))
      .withColumn("plan_type", initcap(lower(trim(col("plan_type")))))
      .withColumn("network_type", standardizeNetwork(col("network_type")))
      .withColumn("customer_status", standardizeCustomerStatus(col("customer_status")))
      .withColumn("payment_status", standardizePaymentStatus(col("payment_status")))
      .withColumn("voice_minutes", coalesce(col("voice_minutes"), lit(0L)))
      .withColumn("sms_count", coalesce(col("sms_count"), lit(0L)))
      .withColumn("complaints_count", coalesce(col("complaints_count"), lit(0)))

    standardized
  }

  private def standardizeGender(value: org.apache.spark.sql.Column): org.apache.spark.sql.Column = {
    when(value.isNull, lit("Unknown"))
      .when(upper(trim(value)).isin("M", "MALE"), lit("Male"))
      .when(upper(trim(value)).isin("F", "FEMALE"), lit("Female"))
      .when(upper(trim(value)).isin("OTHER", "NON-BINARY"), lit("Other"))
      .otherwise(initcap(lower(trim(value))))
  }

  private def standardizeCity(value: org.apache.spark.sql.Column): org.apache.spark.sql.Column = {
    val normalized = lower(trim(value))
    when(value.isNull, lit("Unknown"))
      .when(length(normalized) === 0, lit("Unknown"))
      .when(normalized.isin("bombay", "mumbai city", "mum"), lit("Mumbai"))
      .when(normalized.isin("bangalore", "blr"), lit("Bengaluru"))
      .when(normalized.isin("madras", "chn"), lit("Chennai"))
      .when(normalized.isin("new delhi", "ncr"), lit("Delhi"))
      .otherwise(initcap(normalized))
  }

  private def standardizeState(value: org.apache.spark.sql.Column): org.apache.spark.sql.Column = {
    val normalized = upper(trim(value))
    when(value.isNull || length(trim(value)) === 0, lit("Unknown"))
      .when(normalized.isin("MH", "MAHARASHTRA"), lit("Maharashtra"))
      .when(normalized.isin("KA", "KARNATAKA"), lit("Karnataka"))
      .when(normalized.isin("TN", "TAMIL NADU"), lit("Tamil Nadu"))
      .when(normalized.isin("DL", "DELHI", "NCT"), lit("Delhi"))
      .when(normalized.isin("TS", "TELANGANA"), lit("Telangana"))
      .when(normalized.isin("GJ", "GUJARAT"), lit("Gujarat"))
      .when(normalized.isin("WB", "WEST BENGAL"), lit("West Bengal"))
      .when(normalized.isin("UP", "UTTAR PRADESH"), lit("Uttar Pradesh"))
      .otherwise(initcap(lower(trim(value))))
  }

  private def standardizeNetwork(value: org.apache.spark.sql.Column): org.apache.spark.sql.Column = {
    when(value.isNull, lit("Unknown"))
      .when(upper(trim(value)).isin("4G", "LTE"), lit("4G"))
      .when(upper(trim(value)).isin("5G", "NR"), lit("5G"))
      .otherwise(initcap(lower(trim(value))))
  }

  private def standardizeCustomerStatus(value: org.apache.spark.sql.Column): org.apache.spark.sql.Column = {
    when(value.isNull, lit("Invalid"))
      .when(upper(trim(value)).isin("ACTIVE", "LIVE"), lit("Active"))
      .when(upper(trim(value)).isin("SUSPENDED", "BARRED"), lit("Suspended"))
      .when(upper(trim(value)).isin("CLOSED", "INACTIVE"), lit("Closed"))
      .otherwise(lit("Invalid"))
  }

  private def standardizePaymentStatus(value: org.apache.spark.sql.Column): org.apache.spark.sql.Column = {
    when(value.isNull, lit("Invalid"))
      .when(upper(trim(value)).isin("PAID", "SUCCESS", "SUCCESSFUL"), lit("Paid"))
      .when(upper(trim(value)).isin("PENDING", "PROCESSING"), lit("Pending"))
      .when(upper(trim(value)).isin("FAILED", "FAILURE"), lit("Failed"))
      .otherwise(lit("Invalid"))
  }

  /** Keep the latest recharge record for each non-null customer ID. */
  private def deduplicateByCustomerId(typed: DataFrame): (DataFrame, Long) = {
    val latestFirst = Window
      .partitionBy(col("customer_id"))
      .orderBy(
        col("last_recharge_date").desc_nulls_last,
        col("activation_date").desc_nulls_last,
        col("monthly_bill").desc_nulls_last,
        col("customer_name").asc_nulls_last
      )

    val ranked = typed.withColumn(
      "_dedupe_rank",
      when(col("customer_id").isNull, lit(1)).otherwise(row_number().over(latestFirst))
    )
    val duplicateCount = ranked.filter(col("_dedupe_rank") > 1).count()
    val unique = ranked.filter(col("_dedupe_rank") === 1).drop("_dedupe_rank")
    (unique, duplicateCount)
  }

  private def isValidRecord(): org.apache.spark.sql.Column = {
    col("customer_id").isNotNull &&
      col("customer_name").isNotNull && length(col("customer_name")) > 0 &&
      col("age").between(18, 100) &&
      col("plan_type").isin("Prepaid", "Postpaid", "Family", "Business") &&
      col("plan_amount").between(49.0, 10000.0) &&
      col("data_used_gb").between(0.0, 2000.0) &&
      col("data_limit_gb").between(0.1, 2000.0) &&
      col("voice_minutes") >= 0 && col("sms_count") >= 0 &&
      col("monthly_bill").between(0.0, 20000.0) &&
      col("payment_status").isin("Paid", "Pending", "Failed") &&
      col("network_type").isin("4G", "5G") &&
      col("customer_status").isin("Active", "Suspended", "Closed") &&
      col("complaints_count").between(0, 100) &&
      col("churn").isin(0, 1) &&
      col("activation_date").isNotNull &&
      col("last_recharge_date").isNotNull &&
      col("last_recharge_date") >= col("activation_date") &&
      col("activation_date") <= current_date() &&
      col("last_recharge_date") <= current_date()
  }

  /** Create reusable analytical features only after quality filters pass. */
  private def addCustomerAnalytics(clean: DataFrame): DataFrame = {
    val usagePct = when(col("data_limit_gb") > 0,
      round(col("data_used_gb") / col("data_limit_gb") * 100.0, 2))
      .otherwise(lit(null).cast(DoubleType))

    val withCoreFeatures = clean
      .withColumn("tenure_months", greatest(lit(0), floor(months_between(current_date(), col("activation_date"))).cast(IntegerType)))
      .withColumn("age_group",
        when(col("age") < 25, lit("18-24"))
          .when(col("age") < 35, lit("25-34"))
          .when(col("age") < 50, lit("35-49"))
          .when(col("age") < 65, lit("50-64"))
          .otherwise(lit("65+")))
      .withColumn("data_usage_percentage", usagePct)
      .withColumn("usage_category",
        when(col("data_usage_percentage") > 100, lit("Over Limit"))
          .when(col("data_usage_percentage") >= 80, lit("High"))
          .when(col("data_usage_percentage") >= 40, lit("Moderate"))
          .otherwise(lit("Low")))
      .withColumn("bill_category",
        when(col("monthly_bill") >= 2000, lit("Premium"))
          .when(col("monthly_bill") >= 800, lit("High"))
          .when(col("monthly_bill") >= 300, lit("Standard"))
          .otherwise(lit("Budget")))
      .withColumn("recharge_recency_days", datediff(current_date(), col("last_recharge_date")))
      .withColumn("recharge_recency_category",
        when(col("recharge_recency_days") <= 7, lit("Recent"))
          .when(col("recharge_recency_days") <= 30, lit("Due Soon"))
          .otherwise(lit("Overdue")))
      .withColumn("high_value_customer",
        (col("monthly_bill") >= 799.0) && (col("customer_status") === "Active"))
      .withColumn("data_over_limit", col("data_used_gb") > col("data_limit_gb"))
      .withColumn("customer_risk_category",
        when((col("churn") === 1) || (col("payment_status") === "Failed") || (col("complaints_count") >= 4), lit("High"))
          .when((col("payment_status") === "Pending") || (col("complaints_count") >= 2) || (col("recharge_recency_days") > 30), lit("Medium"))
          .otherwise(lit("Low")))
      .withColumn("customer_segment",
        when(col("churn") === 1, lit("Churned"))
          .when(col("high_value_customer") && (col("customer_risk_category") === "Low"), lit("Premium Loyal"))
          .when(col("customer_risk_category") === "High", lit("At Risk"))
          .when(col("tenure_months") >= 24, lit("Established"))
          .otherwise(lit("Growth")))

    val billRankWindow = Window.partitionBy("city")
      .orderBy(col("monthly_bill").desc, col("customer_id").asc)
    val runningRevenueWindow = Window.partitionBy("city")
      .orderBy(col("activation_date").asc, col("customer_id").asc)
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    withCoreFeatures
      .withColumn("bill_rank_in_city", rank().over(billRankWindow))
      .withColumn("running_revenue_city", round(sum(col("monthly_bill")).over(runningRevenueWindow), 2))
  }

  private def buildCityAnalytics(clean: DataFrame): DataFrame = {
    clean.groupBy("state", "city")
      .agg(
        count(lit(1)).alias("customer_count"),
        round(sum(col("monthly_bill")), 2).alias("total_revenue"),
        round(avg(col("monthly_bill")), 2).alias("average_monthly_bill"),
        round(avg(col("data_used_gb")), 2).alias("average_data_used_gb"),
        sum(when(col("churn") === 1, 1).otherwise(0)).alias("churned_customers"),
        round(avg(col("complaints_count")), 2).alias("average_complaints")
      )
      .withColumn("churn_percentage", round(col("churned_customers") / col("customer_count") * 100.0, 2))
      .orderBy(desc("total_revenue"))
  }

  private def buildStateRevenue(clean: DataFrame): DataFrame = {
    clean.groupBy("state")
      .agg(
        count(lit(1)).alias("customer_count"),
        round(sum(col("monthly_bill")), 2).alias("total_revenue"),
        round(avg(col("monthly_bill")), 2).alias("average_monthly_bill")
      )
      .orderBy(desc("total_revenue"))
  }

  private def buildPlanAnalytics(clean: DataFrame): DataFrame = {
    clean.groupBy("plan_type")
      .agg(
        count(lit(1)).alias("customer_count"),
        round(sum(col("monthly_bill")), 2).alias("total_revenue"),
        round(avg(col("data_used_gb")), 2).alias("average_data_used_gb"),
        round(sum(when(col("churn") === 1, 1).otherwise(0)) / count(lit(1)) * 100.0, 2).alias("churn_percentage"),
        round(sum(when(col("payment_status") === "Failed", 1).otherwise(0)) / count(lit(1)) * 100.0, 2).alias("payment_failure_percentage"),
        round(avg(col("complaints_count")), 2).alias("average_complaints")
      )
      .orderBy(desc("total_revenue"))
  }

  private def buildChurnAnalytics(clean: DataFrame): DataFrame = {
    clean.groupBy("plan_type", "churn")
      .agg(
        count(lit(1)).alias("customer_count"),
        round(sum(col("monthly_bill")), 2).alias("monthly_revenue"),
        round(avg(col("data_used_gb")), 2).alias("average_data_used_gb"),
        round(avg(col("complaints_count")), 2).alias("average_complaints")
      )
      .orderBy("plan_type", "churn")
  }

  private def buildComplaintAnalytics(clean: DataFrame): DataFrame = {
    clean.groupBy("city")
      .agg(
        count(lit(1)).alias("customer_count"),
        sum(col("complaints_count")).alias("total_complaints"),
        round(avg(col("complaints_count")), 2).alias("average_complaints"),
        max(col("complaints_count")).alias("max_complaints_per_customer"),
        sum(when(col("complaints_count") > 0, 1).otherwise(0)).alias("customers_with_complaints")
      )
      .orderBy(desc("total_complaints"))
  }

  private def countRowsWithNullOrBlank(raw: DataFrame): Long = {
    val hasAnyNullOrBlank = textColumns
      .map(name => col(name).isNull || length(trim(col(name))) === 0)
      .reduce(_ || _)
    raw.filter(hasAnyNullOrBlank).count()
  }

  private def buildQualityReport(
      spark: SparkSession,
      inputRecords: Long,
      duplicateRecords: Long,
      nullRecords: Long,
      invalidRecords: Long,
      cleanRecords: Long,
      rejectedRecords: Long
  ): DataFrame = {
    val reportSchema = StructType(Seq(
      StructField("metric", StringType, nullable = false),
      StructField("record_count", LongType, nullable = false)
    ))
    val reportRows = Seq(
      Row("total_input_records", inputRecords),
      Row("duplicate_records", duplicateRecords),
      Row("null_records", nullRecords),
      Row("invalid_records_after_dedup", invalidRecords),
      Row("clean_records", cleanRecords),
      Row("rejected_records", rejectedRecords)
    )
    spark.createDataFrame(spark.sparkContext.parallelize(reportRows), reportSchema)
  }

  private def writeOutputs(
      clean: DataFrame,
      city: DataFrame,
      state: DataFrame,
      plan: DataFrame,
      churn: DataFrame,
      complaints: DataFrame,
      quality: DataFrame,
      outputPath: String
  ): Unit = {
    clean.write.mode("overwrite").partitionBy("state").parquet(s"$outputPath/clean_customer_data")
    clean.write.mode("overwrite").partitionBy("state", "plan_type").parquet(s"$outputPath/final_customer_analytics")
    city.write.mode("overwrite").partitionBy("state").parquet(s"$outputPath/city_analytics")
    state.write.mode("overwrite").partitionBy("state").parquet(s"$outputPath/state_revenue")
    plan.write.mode("overwrite").partitionBy("plan_type").parquet(s"$outputPath/plan_analytics")
    churn.write.mode("overwrite").partitionBy("plan_type").parquet(s"$outputPath/churn_analytics")
    complaints.write.mode("overwrite").parquet(s"$outputPath/complaint_analytics")
    quality.coalesce(1).write.mode("overwrite").option("header", "true").csv(s"$outputPath/data_quality_report")
  }
}
