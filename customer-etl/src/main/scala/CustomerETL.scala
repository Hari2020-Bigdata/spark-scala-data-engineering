import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

object CustomerETL {

  def main(args: Array[String]): Unit = {

    // 1. Initialize Spark
    val spark = SparkSession.builder()
      .appName("Customer Data ETL Pipeline")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // 2. Define input and output paths
    val inputPath = args.headOption
      .getOrElse("customer-etl/data/customers.csv")

    val outputPath = args.drop(1).headOption
      .getOrElse("customer-etl/output")

    // 3. Define explicit CSV schema
    val customerSchema = StructType(Seq(
      StructField("customer_id", IntegerType, true),
      StructField("name", StringType, true),
      StructField("email", StringType, true),
      StructField("city", StringType, true),
      StructField("age", IntegerType, true),
      StructField("spend", DoubleType, true)
    ))

    // 4. Read source CSV
    val rawDF = spark.read
      .format("csv")
      .option("header", "true")
      .schema(customerSchema)
      .load(inputPath)

    println("===== RAW CUSTOMER DATA =====")
    rawDF.show(false)

    println(s"Raw record count: ${rawDF.count()}")

    // 5. Clean and transform customer data
    val cleanedDF = rawDF
      .withColumn("name", trim(col("name")))
      .withColumn("email", trim(col("email")))
      .withColumn("city", trim(col("city")))
      .dropDuplicates("customer_id")
      .na.fill(Map("city" -> "Unknown"))
      .filter(
        col("customer_id").isNotNull &&
        col("name").isNotNull &&
        length(col("name")) > 0 &&
        col("age").isNotNull &&
        col("age") > 0 &&
        col("spend").isNotNull &&
        col("spend") >= 0
      )

    println("===== CLEANED CUSTOMER DATA =====")
    cleanedDF.show(false)

    println(s"Cleaned record count: ${cleanedDF.count()}")

    // 6. Generate city-level business summary
    val citySummaryDF = cleanedDF
      .groupBy("city")
      .agg(
        count("customer_id").alias("total_customers"),
        sum("spend").alias("total_spend"),
        round(avg("spend"), 2).alias("average_spend")
      )
      .orderBy(desc("total_spend"))

    println("===== CITY-WISE CUSTOMER SUMMARY =====")
    citySummaryDF.show(false)

    // 7. Write cleaned customer data to Parquet
    cleanedDF.write
      .mode("overwrite")
      .parquet(s"$outputPath/clean_customers")

    // 8. Write city summary to Parquet
    citySummaryDF.write
      .mode("overwrite")
      .parquet(s"$outputPath/city_summary")

    println("===== ETL PIPELINE COMPLETED =====")

    // 9. Stop Spark
    spark.stop()
  }
}
