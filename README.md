# Spark and Scala Data Engineering

Small, runnable ETL examples using Apache Spark. The repository includes a synthetic banking portfolio pipeline, a customer Parquet pipeline, and JDBC examples in Scala and PySpark.

## Projects

| Project | Entry point | Source | Destination |
|---|---|---|---|
| Scala Spark JDBC ETL | `scala-spark-etl/src/main/scala/ETLFlow.scala` | Orders CSV | MySQL through JDBC |
| Customer ETL | `customer-etl/src/main/scala/CustomerETL.scala` | Customer CSV with an explicit schema | Cleaned customers and city summary in Parquet |
| Banking Customer ETL | `banking-customer-etl/src/main/scala/BankingCustomerETL.scala` | 100,000 synthetic banking customer rows | Cleaned customers, city portfolio, and credit risk Parquet summaries |
| Telecom Customer ETL | `telecom-customer-data-engineering/src/main/scala/TelecomCustomerETL.scala` | 1,000 synthetic telecom customer rows with intentional quality issues | Customer and business analytics in partitioned Parquet, plus a CSV quality report |
| PySpark JDBC ETL | `etl_flow.py` | Orders CSV | SQL database through JDBC; configure the driver and URL |

The banking example uses Spark DataFrame DSL transformations to clean records, derive credit utilization, debt-to-income ratios, and risk tiers, then aggregate portfolio summaries. Its generated dataset is synthetic and contains no real customer information.

The telecom example uses Scala Spark DataFrame DSL transformations to standardize and validate customer data, derive tenure and usage segments, calculate city and plan analytics, rank customers with window functions, and report data quality metrics. Its 1,000-row dataset is fictional and includes deliberate duplicates and invalid values for ETL practice.

The JDBC examples normalize column names, trim strings, validate order fields, remove duplicates, and write using a selected mode. The customer example validates customer records, fills missing cities with `Unknown`, aggregates spend by city, and writes two Parquet datasets.

## Sample data

- Root-level `data.csv`: five customer order rows for the JDBC examples.
- `customer-etl/data/customers.csv`: sample customer records for the Customer ETL.
- `banking-customer-etl/data/banking_customers.csv`: 100,000 reproducible synthetic banking records.
- `telecom-customer-data-engineering/data/customers.csv`: 1,000 fictional telecom records with deliberate data-quality issues.

## Requirements

- Java and sbt for the Scala projects
- Python and PySpark for the Python project
- A reachable SQL database and its JDBC driver for the JDBC examples

Each Scala project has its own `build.sbt`. The Python script accepts a JDBC driver class through `--driver`; pass the driver JAR to Spark with `--jars`.

## Run the Customer ETL

From the repository root:

```powershell
Set-Location customer-etl
sbt 'run data/customers.csv output'
```

The first argument is the input CSV path and the second is the output directory. The output directory contains `clean_customers` and `city_summary` Parquet datasets. Writes use overwrite mode.

## Run the Banking Customer ETL

The committed CSV has 100,000 rows generated with a fixed seed. To regenerate it from the project folder:

```powershell
Set-Location banking-customer-etl
powershell -ExecutionPolicy Bypass -File .\scripts\generate_banking_customers.ps1
```

Run the Spark DataFrame DSL pipeline:

```powershell
sbt 'run data/banking_customers.csv output'
```

The pipeline validates and normalizes customer, account, credit, and loan fields; calculates credit utilization and debt-to-income ratios; assigns a risk tier; and writes `cleaned_customers`, `city_portfolio_summary`, and `credit_risk_summary` Parquet datasets. Output writes use overwrite mode. The generator accepts `-Rows`, `-Seed`, and `-OutputPath` parameters.

The data is for engineering practice only. Names are generated from fixed lists and email addresses use the reserved `.invalid` domain. It does not represent real customers or accounts.

## Configure database credentials

The JDBC examples read these variables in the shell where Spark runs:

- `DB_URL`: JDBC connection URL
- `DB_USER`: database username
- `DB_PASSWORD`: database password

PowerShell example:

```powershell
$env:DB_URL = 'jdbc:mysql://localhost:3306/mydb'
$env:DB_USER = 'etl_user'
$env:DB_PASSWORD = 'your-password'
```

Keep real credentials out of source control. The Customer ETL writes local Parquet output and does not use database credentials.

## Run the Scala JDBC ETL

From the repository root:

```powershell
Set-Location scala-spark-etl
sbt 'run ../data.csv public.cleaned_orders append'
```

The Scala JDBC application uses the MySQL driver class `com.mysql.cj.jdbc.Driver`. Update the JDBC URL and table name for your database. Supported write modes are `append`, `overwrite`, `error`, and `ignore`.

## Run the PySpark JDBC ETL

Install PySpark and provide the JDBC driver JAR for your database. Example for PostgreSQL:

```powershell
python -m pip install pyspark
spark-submit --jars .\postgresql-42.7.5.jar etl_flow.py --input data.csv --table public.cleaned_orders --driver org.postgresql.Driver --mode append
```

Adjust the JAR name, JDBC URL, table, and driver class to match your database.

## Notes

- JDBC destinations must be accessible to the configured database user.
- Spark's JDBC writer sends the credentials to the database connection. Use a secret manager or protected runtime environment for production deployments.
- The sample data is intentionally small. For production workloads, review data quality rules, schema evolution, retry behavior, output retention, and secret management for your environment.
