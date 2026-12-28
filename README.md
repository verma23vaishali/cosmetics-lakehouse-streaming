# Cosmetics Shop Streaming Lakehouse

[![CI](https://github.com/verma23vaishali/cosmetics-lakehouse-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/verma23vaishali/cosmetics-lakehouse-streaming/actions/workflows/ci.yml)

A Bronze/Silver/Gold lakehouse for e-commerce clickstream events, built with Kafka, Spark Structured Streaming, Delta Lake, Airflow and Databricks.

**[Read the full documentation](cosmetics-lakehouse-streaming/README.md)**

## Key results

| Measure | Result |
|---|---|
| Events processed | 450K+ (sample from Dec 1-4, 2019) |
| Duplicate rows quarantined | 24,413 (5.4%) |
| Sessions scored | 24,534 of 103,071 (3+ events) |
| Sessions flagged as anomalous | 2,737 (11.2% of scored sessions) |
| Unit tests | 29 |

See the [analysis report](cosmetics-lakehouse-streaming/reports/eda_report.md) for charts and findings.

## What it does

- Ingests events through Kafka streaming or a batch backfill into one shared Bronze schema
- Checks every row against a 7-rule data quality gate and records why a row failed
- Builds session-level features and flags anomalies with IQR and K-Means
- Aggregates funnel, revenue and session metrics into the Gold layer

## Run it

```bash
git clone https://github.com/verma23vaishali/cosmetics-lakehouse-streaming.git
cd cosmetics-lakehouse-streaming/cosmetics-lakehouse-streaming
pip install -r requirements.txt
PYTHONPATH=. pytest tests/ -v
```
