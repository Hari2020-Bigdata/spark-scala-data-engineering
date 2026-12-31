"""PySpark CSV-to-SQL ETL flow.

Example (PowerShell):
  pip install pyspark
  $env:DB_URL = 'jdbc:postgresql://localhost:5432/mydb'
  $env:DB_USER = 'etl_user'
  $env:DB_PASSWORD = 'your-password'
  spark-submit --jars postgresql-42.7.5.jar etl_flow.py `
    --input data.csv --table public.cleaned_data --driver org.postgresql.Driver

Pass a JDBC driver jar with --jars or configure it in your Spark installation.
Change transform() to implement business-specific rules and types.
"""

from __future__ import annotations

import argparse
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def extract(spark: SparkSession, input_path: str) -> DataFrame:
    """Read a CSV file with a header and infer its column types."""
    return (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .option("mode", "FAILFAST")
        .csv(input_path)
    )


def transform(data: DataFrame) -> DataFrame:
    """Clean and validate the sample customer-order data with PySpark DataFrame DSL."""
    result = data

    # Convert names such as "Customer ID" to "customer_id".
    for old_name in result.columns:
        new_name = "_".join(old_name.strip().lower().split())
        if new_name != old_name:
            result = result.withColumnRenamed(old_name, new_name)

    for field in result.schema.fields:
        if field.dataType.simpleString() == "string":
            result = result.withColumn(
                field.name,
                F.when(F.trim(F.col(field.name)) == "", F.lit(None)).otherwise(
                    F.trim(F.col(field.name))
                ),
            )

    # Cast fields explicitly so the destination table receives numeric values.
    result = result.withColumn("customer_id", F.col("customer_id").cast("int"))
    result = result.withColumn("order_amount", F.col("order_amount").cast("double"))

    # Keep rows with a valid customer ID and a positive order amount.
    result = result.filter(
        F.col("customer_id").isNotNull()
        & F.col("order_amount").isNotNull()
        & (F.col("order_amount") > 0)
    )

    return result.dropDuplicates()


def load(
    data: DataFrame,
    jdbc_url: str,
    table: str,
    user: str,
    password: str,
    driver: str,
    mode: str,
) -> None:
    """Write rows to the destination table using Spark JDBC."""
    (
        data.write.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table)
        .option("user", user)
        .option("password", password)
        .option("driver", driver)
        .option("batchsize", "1000")
        .mode(mode)
        .save()
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Run a PySpark CSV-to-SQL ETL")
    parser.add_argument("--input", required=True, help="CSV path Spark can access")
    parser.add_argument("--table", required=True, help="Destination SQL table")
    parser.add_argument(
        "--mode", choices=("append", "overwrite", "error", "ignore"), default="append"
    )
    parser.add_argument("--driver", required=True, help="JDBC driver class name")
    args = parser.parse_args()

    jdbc_url = os.getenv("DB_URL")
    user = os.getenv("DB_USER")
    password = os.getenv("DB_PASSWORD")
    if not all((jdbc_url, user, password)):
        print("Set DB_URL, DB_USER, and DB_PASSWORD environment variables.", file=sys.stderr)
        return 2

    spark = SparkSession.builder.appName("CSV-to-SQL-ETL").getOrCreate()
    try:
        extracted = extract(spark, args.input)
        transformed = transform(extracted)
        load(transformed, jdbc_url, args.table, user, password, args.driver, args.mode)
        print(f"ETL complete: loaded transformed data into '{args.table}'.")
    except Exception as exc:
        print(f"ETL failed: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

