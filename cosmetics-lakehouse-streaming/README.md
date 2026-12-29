# Cosmetics Shop Streaming Lakehouse

A real-time-capable medallion lakehouse (Bronze → Silver → Gold) for
e-commerce clickstream events, built on Kafka, Spark Structured Streaming,
Delta Lake, Airflow, and Databricks -- plus a rules-based data quality gate,
session-level feature engineering, and dual-method anomaly detection.

## Description

The pipeline ingests clickstream events (view/cart/remove/purchase) from a
real cosmetics retailer's tracking pixel via two parallel paths into an
identical Bronze schema -- a Kafka producer/Structured-Streaming consumer
for the live feed, and a batch backfill loader for the historical CSV
export -- validates every row against a seven-rule data quality gate,
promotes clean records to a deduplicated, typed Silver layer, engineers
session-level behavioral features, flags anomalous sessions with two
independent unsupervised methods, and aggregates funnel/revenue/session
metrics into Gold. Storage format (Delta vs. Parquet) swaps in via a
single config flag with no code changes, and an EDA report with figures
is auto-generated from the Gold output on every run.

## Key Responsibilities Demonstrated

- Designed a dual-path ingestion layer -- Kafka producer + Spark
  Structured Streaming consumer for live events, and a batch backfill
  loader for historical exports -- writing to one shared Bronze schema
- Built a seven-rule data quality gate (schema/timestamp validity, event-type
  domain, referential completeness, negative-price and missing-price-on-transaction
  checks, and exact-duplicate detection) that quarantines failing rows with
  the specific reason attached rather than silently dropping them
- Engineered session-level behavioral features (event velocity, cart-to-view
  ratio, unique products/categories touched, inter-event timing) from raw
  event sequences
- Implemented dual-method anomaly detection (IQR on behavioral ratios +
  K-Means distance-from-centroid) and fixed a real degenerate-statistics bug
  the heavily right-skewed session-length distribution caused in the naive
  IQR approach
- Built the same medallion transforms to run two ways -- local/CI Parquet
  demo and a Databricks notebook targeting Delta/Unity Catalog -- behind one
  storage-format toggle, with Airflow orchestrating the batch side end to end
- Structured the codebase with unit tests, Docker for the
  full streaming stack, and a CI workflow for production readiness

## Technology Used

Python, PySpark, Apache Kafka, Delta Lake, Apache Airflow, Databricks
(notebook + Unity Catalog target), Docker, scikit-learn
(K-Means), pandas, pytest, GitHub Actions.

---

## Results Snapshot

Run on the included 225K-row sample (Dec 1-4, 2019), 222,631 rows after
the DQ gate promoted clean records to Silver:

| Data Quality | Anomaly Detection |
|---|---|
| 2,314 exact-duplicate rows quarantined (1.0% of Bronze) | 65,957 total sessions, 16,006 scorable (3+ events) |
| 57 rows missing `user_session` quarantined | 1,950 (12.2%) flagged by at least one method |
| 98.3% of events have no `category_code` | 185 (1.2%) flagged by **both** methods |


## Project Structure

```
cosmetics-lakehouse-streaming/
├── src/
│   ├── utils/                        # shared Spark schemas, SparkSession factory, format toggle
│   ├── kafka_streaming/
│   │   ├── producer.py               # CSV -> Kafka, replays events at N events/sec
│   │   └── consumer_bronze_stream.py # Kafka -> Bronze, Spark Structured Streaming + DLQ
│   ├── ingestion/
│   │   └── bronze_batch_ingest.py    # CSV -> Bronze, backfill / local-demo path
│   ├── quality/
│   │   └── data_quality_checks.py    # 7-rule DQ gate
│   ├── transform/
│   │   ├── silver_transform.py       # typed, deduped, partitioned by event_date
│   │   └── gold_aggregate.py         # funnel, revenue, top products, session features, anomalies
│   ├── features/
│   │   └── session_features.py       # session-level feature engineering
│   └── ml/
│       └── anomaly_detection.py      # IQR + K-Means, dual-method
├── airflow_dags/
│   └── cosmetics_lakehouse_dag.py    # daily batch-side orchestration
├── databricks_notebooks/
│   └── gold_layer_analytics.py       # Delta / Unity Catalog variant
├── docker/
│   ├── docker-compose.yml            # Kafka, Zookeeper, Spark, Airflow
│   └── Dockerfile
├── data/raw_sample/                  # 225K-row sample (Dec 1-4 2019) shipped with the repo
├── tests/                            # 38 unit tests + 2 Delta Lake tests
├── reports/
│   ├── generate_eda_report.py
│   ├── eda_report.md
│   └── figures/
├── requirements.txt
└── .github/workflows/ci.yml
```

## Setup

```bash
python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt

export PYTHONPATH=.
export LAKEHOUSE_FORMAT=parquet    # or "delta" with Maven Central access
```

## Run

```bash
# 1. Bronze (batch/backfill path -- no broker required)
python -m src.ingestion.bronze_batch_ingest --input "data/raw_sample/events_batch_2019-12-01_02.csv" --mode overwrite
python -m src.ingestion.bronze_batch_ingest --input "data/raw_sample/events_incremental_2019-12-03_04.csv" --mode append

# 2. Silver (DQ gate embedded)
python -m src.transform.silver_transform

# 3. Feature engineering + anomaly detection
python -m src.features.session_features
python -m src.ml.anomaly_detection

# 4. Gold
python -m src.transform.gold_aggregate

# 5. EDA report + figures
python reports/generate_eda_report.py
```

This runs the full pipeline: Bronze ingest → DQ gate → Silver →
feature engineering → anomaly detection → Gold → `reports/eda_report.md`.

### Running the real streaming path

```bash
docker compose -f docker/docker-compose.yml up -d
python -m src.kafka_streaming.producer \
  --input data/raw_sample/events_incremental_2019-12-03_04.csv \
  --events-per-second 500
# in another terminal:
docker compose -f docker/docker-compose.yml exec spark-master \
  spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /app/src/kafka_streaming/consumer_bronze_stream.py
```

### Airflow

```bash
# airflow-webserver service in docker-compose.yml mounts airflow_dags/ automatically
docker compose -f docker/docker-compose.yml up -d airflow-webserver
# UI at localhost:8082, DAG: cosmetics_lakehouse_daily
```

## Test

```bash
pytest tests/ -v
```

38 unit tests across Bronze ingestion, the DQ gate, session feature
engineering, anomaly detection, Gold aggregation, and Kafka producer payload
shape.

Two more tests need the Delta package from Maven Central, so they are skipped
by default and run as their own CI job:

```bash
LAKEHOUSE_FORMAT=delta pytest tests/test_delta_bronze.py -v
```

They check that a retried streaming batch is written only once, and that the
stream can append to a table created by the batch backfill.

## Docker

```bash
docker build -t cosmetics-lakehouse-streaming -f docker/Dockerfile .
docker run --rm -v $(pwd)/reports:/app/reports cosmetics-lakehouse-streaming
```
