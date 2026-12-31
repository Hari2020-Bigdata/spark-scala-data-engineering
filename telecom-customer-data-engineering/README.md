# Telecom Customer Data Engineering

A local telecom ETL example for an Airtel-like fictional operator. It uses Scala 2.12 and Apache Spark 3.5.8 DataFrame DSL APIs. It does not use Spark SQL query strings.

All names and usage values are generated for this project. Every email-like identity is omitted because the required input schema has no email field. No actual Airtel data or customer records are used.

## Project layout

```text
telecom-customer-data-engineering/
  data/customers.csv
  output/                         # generated locally; ignored by Git
  project/build.properties
  scripts/generate_customers.ps1
  src/main/scala/TelecomCustomerETL.scala
  build.sbt
  README.md
```

## Dataset and deliberate data-quality cases

`data/customers.csv` has exactly 1,000 data rows and the requested 20 columns. It contains 30 repeated customer IDs, blank city/state/gender/name values, malformed and out-of-range numeric values, negative data usage, inconsistent city/state spelling and casing, invalid payment statuses, malformed dates, and high monthly-bill outliers.

The CSV is synthetic. Customer names come from fixed fictional name lists; amounts, usage, dates, and statuses are generated from a fixed seed. Regenerate it with:

```cmd
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\generate_customers.ps1
```

The generator rejects a row count other than 1,000 so the committed sample remains at the requested size.

## Requirements and run

- JDK 17 (Spark 3.5.8 supports Java 8, 11, and 17)
- sbt 2.1.4 or another sbt launcher able to run this project
- Network access the first time, so sbt can download Spark dependencies

From Windows Command Prompt:

```cmd
cd /d C:\path\to\spark-scala-data-engineering\telecom-customer-data-engineering
sbt "run data/customers.csv output"
```

The first argument is the CSV path and the second is the output directory. Both have defaults in the application. This runs Spark locally with `local[*]`.

## Data quality and deduplication rules

The source is read with an explicit 20-column schema. Source columns are initially strings so malformed values remain available for quality reporting. Numeric fields are cast to their target types; invalid casts become null. Dates use `yyyy-MM-dd`; invalid dates become null. Empty strings are treated as null for the null-row metric.

Duplicate records are counted as extra rows beyond the first for a non-null `customer_id`. The latest `last_recharge_date` wins; activation date, bill amount, and name provide deterministic tie-breakers. Null customer IDs are not collapsed together and are rejected by validation.

Validation accepts ages 18–100, plan amounts from 49 through 10,000, data usage from 0 through 2,000 GB, positive data limits through 2,000 GB, non-negative voice/SMS counts, bills from 0 through 20,000, canonical payment states (`Paid`, `Pending`, `Failed`), known network/customer states, non-negative complaints through 100, and churn values 0 or 1. Both dates must parse, recharge cannot precede activation, and neither date may be in the future.

City/state/gender missing values become `Unknown`; missing voice minutes, SMS count, and complaints count become zero. Missing values in fields needed for validation are retained as null until the record is rejected. The report's null-record count is independent and can overlap with duplicate or invalid counts. `rejected_records` is `input_records - clean_records`, so it counts each rejected input row once.

## Transformation walkthrough

| Business requirement | Before | Spark Scala DSL | After / expected result |
|---|---|---|---|
| Read with explicit schema | CSV text with malformed values | `spark.read.format("csv").schema(sourceSchema).option("mode", "PERMISSIVE")` | A typed 20-column source DataFrame; all source fields begin as strings so invalid values can be measured. |
| Inspect/count source | Raw rows | `rawDF.show(12, false)` and `rawDF.count()` | Sample rows and the exact 1,000-row input count are logged. |
| Find duplicate IDs | Parsed customer IDs | `row_number().over(Window.partitionBy("customer_id").orderBy(last_recharge_date.desc_nulls_last, ...))` | Extra duplicate rows are counted; latest recharge record is retained. |
| Count null records | Blank or null source fields | `raw.filter(columns.map(c => col(c).isNull || length(trim(col(c))) === 0).reduce(_ || _)).count()` | One count of rows with at least one missing/blank field. |
| Trim and case-normalize | Whitespace and mixed case | `trim`, `lower`, `upper`, and `initcap` in `normalizeAndCast` | Names and plan labels are readable and comparisons are stable. |
| Standardize locations | `BOMBAY`, `mumbai city`, `Bangalore`, `MH`, etc. | `standardizeCity` and `standardizeState` map aliases with `when`/`isin` | Known aliases become canonical city/state names; missing locations become `Unknown`. |
| Cast types | Numeric/date strings | `cast(LongType/IntegerType/DoubleType)` and `to_date(..., "yyyy-MM-dd")` | IDs, age, amounts, usage, counts, and dates have appropriate Spark types; malformed parses become null. |
| Fill safe nulls | Missing voice/SMS/complaint counts | `coalesce(col("voice_minutes"), lit(0L))` (same for SMS/complaints) | Optional activity counts are zero; required financial/date fields remain null for validation. |
| Validate age | Null, malformed, underage, or extreme ages | `col("age").between(18, 100)` | Only plausible adult customer ages pass. |
| Validate plan amount | Negative, malformed, or implausible plan prices | `col("plan_amount").between(49.0, 10000.0)` | Valid plan prices remain; invalid casts and out-of-range prices are rejected. |
| Validate data usage | Negative, malformed, or extreme usage | `col("data_used_gb").between(0.0, 2000.0)` and positive data-limit check | Usage is non-negative and has a valid allowance denominator. |
| Validate monthly bill | Malformed or high bill outlier | `col("monthly_bill").between(0.0, 20000.0)` | Extreme bills and invalid numeric strings are rejected. |
| Validate payment/customer state | Mixed casing and unknown labels | `standardizePaymentStatus` then `.isin("Paid", "Pending", "Failed")` | Known synonyms map to canonical values; unknown statuses are rejected. |
| Validate dates | Invalid format, future, or recharge before activation | `to_date`, `isNotNull`, date comparison, and `<= current_date()` | Only parseable, chronological, non-future customer dates pass. |
| Create tenure | Activation date | `floor(months_between(current_date(), col("activation_date")))` | Non-negative `tenure_months`. |
| Create age group | Valid age | `when(age < 25, "18-24") ...` | Bands: 18–24, 25–34, 35–49, 50–64, 65+. |
| Create usage category | Usage divided by data limit | `data_usage_percentage` with `when` bands | Low (<40%), Moderate (40–79.99%), High (80–100%), Over Limit (>100%). |
| Create bill category | Valid monthly bill | `when(monthly_bill >= 2000, "Premium") ...` | Budget, Standard, High, or Premium bill bands. |
| Create recharge recency | Days since last recharge | `datediff(current_date(), last_recharge_date)` plus `when` | Recent (≤7 days), Due Soon (8–30), or Overdue (>30). |
| Flag high-value customer | Active status and bill amount | `(monthly_bill >= 799.0) && (customer_status === "Active")` | Boolean `high_value_customer`. |
| Calculate usage percent/over-limit | Used GB and allowance GB | `round(data_used_gb / data_limit_gb * 100, 2)` and `data_used_gb > data_limit_gb` | Numeric `data_usage_percentage` and Boolean `data_over_limit`. |
| Assign risk and segment | Churn, payment, complaints, recharge, tenure | `when` expressions in `addCustomerAnalytics` | High/Medium/Low risk and Churned/Premium Loyal/At Risk/Established/Growth segment. These are transparent business heuristics. |
| Rank bills by city | Clean customer bills | `rank().over(Window.partitionBy("city").orderBy(monthly_bill.desc, customer_id.asc))` | `bill_rank_in_city`, with highest bill ranked first. |
| City running revenue | Bills ordered by activation date and ID | `sum(monthly_bill).over(cityWindow.rowsBetween(unboundedPreceding, currentRow))` | `running_revenue_city` for each city, in a deterministic order. |
| Total revenue | Clean monthly bills | `sum(col("monthly_bill"))` | Logged billed monthly revenue; this is not cash collected. |
| City/state/plan/churn analytics | Clean analytics rows | `groupBy(...).agg(count, sum, avg, when...)` | Customer counts, billed revenue, average usage, churn %, payment failure %, and complaint statistics. |
| Final customer analytics | Clean rows plus derived features | DataFrame columns plus city windows | Partitioned customer-level Parquet dataset with all derived features and window metrics. |

## Output datasets

| Output path | Contents | Partitioning |
|---|---|---|
| `output/clean_customer_data` | Valid deduplicated customer rows and derived customer features | `state` |
| `output/final_customer_analytics` | Final customer-level dataset including city bill rank and running revenue | `state`, `plan_type` |
| `output/city_analytics` | City counts, billed revenue, usage, churn, complaints | `state` |
| `output/state_revenue` | State customer count and billed revenue | `state` |
| `output/plan_analytics` | Plan revenue, average data usage, churn percentage, payment failure percentage, complaints | `plan_type` |
| `output/churn_analytics` | Customer count and revenue grouped by plan and churn value | `plan_type` |
| `output/complaint_analytics` | City-level complaint totals and averages | None |
| `output/data_quality_report` | One CSV part file with input, duplicate, null, invalid, clean, and rejected counts | None |

All output writes use overwrite mode. The `output/` directory is generated locally and is ignored by Git.

## Git commands (Windows CMD)

From the parent folder that contains this project, create a new GitHub repository first, then:

```cmd
cd /d C:\path\to\telecom-customer-data-engineering
git init
git add README.md build.sbt project src data scripts
git commit -m "Add telecom customer Spark ETL"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/telecom-customer-data-engineering.git
git push -u origin main
```

If this project is kept inside an existing Git repository, skip `git init` and `git remote add`; add and commit the project folder from the parent repository instead.
