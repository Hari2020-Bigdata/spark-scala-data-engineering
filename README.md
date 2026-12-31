# Spark and Scala Data Engineering

Small, runnable ETL examples using Apache Spark. The repository currently includes a Scala Spark JDBC pipeline and a PySpark equivalent.

## Projects

| Project | Entry point | Source | Destination |
|---|---|---|---|
| Scala Spark ETL | `scala-spark-etl/src/main/scala/ETLFlow.scala` | CSV | MySQL through JDBC |
| PySpark ETL | `etl_flow.py` | CSV | SQL database through JDBC; configure the driver and URL for your database |

Both flows read a CSV with a header, normalize column names, trim string values, cast `customer_id` and `order_amount`, discard invalid or non-positive orders, remove duplicates, and write the result using the selected mode.

## Sample data

The root-level `data.csv` contains five customer order rows. Column names such as `Customer ID` are normalized to `customer_id`.

## Requirements

- Java and sbt for the Scala project
- Python and PySpark for the Python project
- A reachable SQL database and its JDBC driver
- Database and table permissions for the configured user

The Scala build is in `scala-spark-etl/build.sbt`. The Python script accepts a JDBC driver class through `--driver`; pass the driver JAR to Spark with `--jars`.

## Configure database credentials

Set these environment variables in the shell where Spark runs:

- `DB_URL`: JDBC connection URL
- `DB_USER`: database username
- `DB_PASSWORD`: database password

PowerShell example:

```powershell
$env:DB_URL = 'jdbc:mysql://localhost:3306/mydb'
$env:DB_USER = 'etl_user'
$env:DB_PASSWORD = 'your-password'
```

Keep real credentials out of source control. These examples use the environment at runtime.

## Run the Scala ETL

From the repository root:

```powershell
Set-Location scala-spark-etl
sbt 'run ../data.csv public.cleaned_orders append'
```

The Scala application uses the MySQL JDBC driver class `com.mysql.cj.jdbc.Driver`. Update the JDBC URL and table name for your database. Supported write modes are `append`, `overwrite`, `error`, and `ignore`.

## Run the PySpark ETL

Install PySpark and provide the JDBC driver JAR for your database. Example for PostgreSQL:

```powershell
python -m pip install pyspark
spark-submit --jars .\postgresql-42.7.5.jar etl_flow.py --input data.csv --table public.cleaned_orders --driver org.postgresql.Driver --mode append
```

Adjust the JAR name, JDBC URL, table, and driver class to match your database.

## Notes

- The destination table must be accessible to the configured database user.
- Spark's JDBC writer sends the credentials to the database connection. Use a secret manager or protected runtime environment for production deployments.
- The sample CSV is intentionally small. For production workloads, review schema enforcement, data quality rules, table creation, retry behavior, and secret management for your environment.
