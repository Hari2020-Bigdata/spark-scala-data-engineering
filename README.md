# Spark Data Engineering Projects

This repository contains two standalone Apache Spark data engineering projects. Both use fictional synthetic customer data for ETL practice.

## Projects

| Project | Entry point | Input | Outputs |
|---|---|---|---|
| Banking Customer Data Engineering | `banking-customer-data-engineering/src/main/scala/BankingCustomerETL.scala` | 100,000 synthetic banking customer records | Clean customer data, city portfolio summary, and credit risk summary in Parquet |
| Telecom Customer Data Engineering | `telecom-customer-data-engineering/src/main/scala/TelecomCustomerETL.scala` | 1,000 fictional telecom customer records with intentional quality issues | Customer and business analytics in partitioned Parquet, plus a CSV quality report |

## Banking Customer Data Engineering

The Scala DataFrame pipeline cleans and validates customer, account, credit, and loan fields. It derives credit utilization, debt-to-income ratios, and risk tiers, then produces portfolio summaries.

The committed CSV contains 100,000 synthetic records. To regenerate it from the project directory:

```powershell
Set-Location banking-customer-data-engineering
powershell -ExecutionPolicy Bypass -File .\scripts\generate_banking_customers.ps1
```

Run the pipeline with sbt:

```powershell
sbt 'run data/banking_customers.csv output'
```

The project writes `cleaned_customers`, `city_portfolio_summary`, and `credit_risk_summary` Parquet datasets. Writes use overwrite mode. The generator accepts `-Rows`, `-Seed`, and `-OutputPath` parameters. Names are generated from fixed lists and email addresses use the reserved `.invalid` domain; records do not represent real customers or accounts.

## Telecom Customer Data Engineering

The Scala Spark DataFrame DSL pipeline standardizes and validates telecom customer fields, derives tenure and usage segments, calculates city, state, and plan analytics, ranks customers with window functions, and reports data quality metrics. The input has exactly 1,000 fictional records and deliberately includes duplicates and invalid values.

From the repository root, run:

```powershell
Set-Location telecom-customer-data-engineering
sbt 'run data/customers.csv output'
```

The project writes cleaned customer data, final customer analytics, city, state, plan, churn, and complaint analytics in Parquet, plus a CSV data quality report. The README in the project folder documents each transformation, setup, and output in more detail.

## Requirements

- A supported JDK and sbt for the Scala projects. Follow the Spark and Scala versions declared in each project's `build.sbt`.
- Local output folders are generated at runtime and are ignored by Git.

## Synthetic data note

All committed customer data is fictional and intended for software engineering practice. It contains no real banking or telecom customer information.
