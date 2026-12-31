import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StringType

object ETLFlow {
  def main(args: Array[String]): Unit = {
    if (args.length != 3) {
      System.err.println("Usage: ETLFlow <input-csv> <table-name> <append|overwrite|error|ignore>")
      System.exit(2)
    }

    val inputPath = args(0)
    val tableName = args(1)
    val writeMode = args(2)
    val jdbcUrl = sys.env.getOrElse("DB_URL", sys.error("Set DB_URL first"))
    val dbUser = sys.env.getOrElse("DB_USER", sys.error("Set DB_USER first"))
    val dbPassword = sys.env.getOrElse("DB_PASSWORD", sys.error("Set DB_PASSWORD first"))

    val spark = SparkSession.builder()
      .appName("Scala-Spark-MySQL-ETL")
      .master("local[*]")
      .getOrCreate()

    try {
      val extracted = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("mode", "FAILFAST")
        .csv(inputPath)

      val normalizedNames = extracted.columns.foldLeft(extracted) { (df, oldName) =>
        val newName = oldName.trim.toLowerCase.split("\\s+").mkString("_")
        if (oldName == newName) df else df.withColumnRenamed(oldName, newName)
      }

      val trimmedStrings = normalizedNames.schema.fields.foldLeft(normalizedNames) { (df, field) =>
        if (field.dataType == StringType) {
          val cleaned = trim(col(field.name))
          df.withColumn(
            field.name,
            when(cleaned === "", lit(null).cast("string")).otherwise(cleaned)
          )
        } else {
          df
        }
      }

      val transformed: DataFrame = trimmedStrings
        .withColumn("customer_id", col("customer_id").cast("int"))
        .withColumn("order_amount", col("order_amount").cast("double"))
        .filter(
          col("customer_id").isNotNull &&
            col("order_amount").isNotNull &&
            (col("order_amount") > 0)
        )
        .dropDuplicates()

      transformed.write
        .format("jdbc")
        .option("url", jdbcUrl)
        .option("dbtable", tableName)
        .option("user", dbUser)
        .option("password", dbPassword)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("batchsize", "1000")
        .mode(writeMode)
        .save()

      println(s"ETL complete: loaded transformed data into '$tableName'.")
    } finally {
      spark.stop()
    }
  }
}

