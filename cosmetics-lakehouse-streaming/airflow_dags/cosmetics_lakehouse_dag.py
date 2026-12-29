"""
Airflow DAG: orchestrates the batch side of the medallion lakehouse.

The Kafka -> Bronze streaming consumer (src/kafka_streaming/consumer_bronze_stream.py)
runs continuously outside of Airflow as its own long-lived Structured
Streaming job. This DAG owns everything downstream of Bronze, on a daily
schedule: data-quality gate -> Silver -> feature engineering -> anomaly
detection -> Gold, plus a historical backfill path for days that were loaded
before the streaming consumer existed.

    backfill_bronze_if_needed (batch CSV load; skipped when no file has the run date)
                |
                v
         silver_transform  (DQ gate embedded; quarantines bad rows)
                |
        +-------+-------+
        v               v
  session_features   gold_aggregate
        |
        v
  anomaly_detection

A run fails loudly (task failure, not a swallowed warning) if the DQ gate
quarantines more than DQ_FAILURE_THRESHOLD of a day's rows -- that's a
signal something upstream broke, not just normal data mess.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.exceptions import AirflowFailException, AirflowSkipException

DQ_FAILURE_THRESHOLD = 0.15  # fail the run if >15% of a day's Bronze rows quarantine

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
}


def _task_ingest_bronze_backfill(**context):
    from src.ingestion.bronze_batch_ingest import find_backfill_files, ingest

    ds = context["ds"]
    files = find_backfill_files(ds)
    if not files:
        # Normal once streaming is live: there is nothing to backfill.
        raise AirflowSkipException(f"No batch export file for {ds}")
    return sum(ingest(input_glob=f, mode="append") for f in files)


def _task_silver_transform(**context):
    from src.transform.silver_transform import transform

    result = transform()
    quarantine_ratio = (
        result["quarantined_rows"] / result["total_rows"] if result["total_rows"] else 0
    )
    if quarantine_ratio > DQ_FAILURE_THRESHOLD:
        raise AirflowFailException(
            f"DQ gate quarantined {quarantine_ratio:.1%} of rows "
            f"(threshold {DQ_FAILURE_THRESHOLD:.0%}) -- failing run for investigation "
            f"instead of silently loading a degraded Silver table."
        )
    context["ti"].xcom_push(key="dq_summary", value=result)


def _task_session_features(**context):
    from src.features.session_features import run

    run()


def _task_anomaly_detection(**context):
    from src.ml.anomaly_detection import run

    run()


def _task_gold_aggregate(**context):
    from src.transform.gold_aggregate import run

    run()


with DAG(
    dag_id="cosmetics_lakehouse_daily",
    description="Bronze DQ gate -> Silver -> features/anomalies -> Gold, daily",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2019, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "streaming", "cosmetics-shop"],
) as dag:

    backfill_bronze = PythonOperator(
        task_id="backfill_bronze_if_needed",
        python_callable=_task_ingest_bronze_backfill,
    )

    silver_transform = PythonOperator(
        task_id="silver_transform_with_dq_gate",
        python_callable=_task_silver_transform,
        # Run when the backfill succeeded or was skipped, but not if it failed.
        trigger_rule="none_failed",
    )

    session_features = PythonOperator(
        task_id="session_feature_engineering",
        python_callable=_task_session_features,
    )

    anomaly_detection = PythonOperator(
        task_id="anomaly_detection",
        python_callable=_task_anomaly_detection,
    )

    gold_aggregate = PythonOperator(
        task_id="gold_aggregate",
        python_callable=_task_gold_aggregate,
    )

    done = EmptyOperator(task_id="pipeline_complete")

    backfill_bronze >> silver_transform
    silver_transform >> session_features >> anomaly_detection >> done
    silver_transform >> gold_aggregate >> done
