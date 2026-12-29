# Cosmetics Shop Streaming Lakehouse

[![CI](https://github.com/verma23vaishali/cosmetics-lakehouse-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/verma23vaishali/cosmetics-lakehouse-streaming/actions/workflows/ci.yml)

A Bronze/Silver/Gold lakehouse for e-commerce clickstream events, built with Kafka, Spark Structured Streaming, Delta Lake, Airflow and Databricks.

**[Read the full documentation](cosmetics-lakehouse-streaming/README.md)**

## Key results

| Measure | Result |
|---|---|
| Events processed | 225K (sample from Dec 1-4, 2019) |
| Duplicate rows quarantined | 2,314 (1.0%) |
| Sessions scored | 16,006 of 65,957 (3+ events) |
| Sessions flagged as anomalous | 1,950 (12.2% of scored sessions) |
| Unit tests | 38, plus 2 Delta Lake tests |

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
