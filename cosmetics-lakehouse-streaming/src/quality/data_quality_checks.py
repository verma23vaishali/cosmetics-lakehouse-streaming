"""
Rules-based data quality gate, applied to Bronze before rows are promoted to
Silver. Same pattern as the standalone Data Quality Monitoring Framework
project: each rule is independent, every row is checked against all rules in
one pass, and rows that fail *any* rule are quarantined with the specific
reason(s) attached rather than silently dropped -- the point is a triage-able
exception log, not a black hole.

Rules implemented:
  R1  event_time parses to a valid timestamp
  R2  event_type is one of the four known values
  R3  product_id is present (every event is tied to a product)
  R4  user_session is present (every event belongs to a session)
  R5  price is non-negative when present (a negative price is not a
      missing value, it's a broken record)
  R6  price is present for 'cart'/'purchase' events (a checkout event with
      no price is not usable for revenue reporting even if everything else
      about it looks fine)
  R7  exact full-row duplicate (Kafka at-least-once delivery + producer
      retries can and will re-send a message)

Returns (clean_df, quarantined_df, summary_dict) so callers can both persist
the clean rows and act on the summary (fail a pipeline run, alert, etc.).
"""

from dataclasses import dataclass, asdict
from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    to_timestamp,
    array,
    array_except,
    when,
    lit,
    size,
    concat_ws,
)

from src.utils.schema import VALID_EVENT_TYPES


@dataclass
class DQSummary:
    total_rows: int
    clean_rows: int
    quarantined_rows: int
    failures_by_rule: dict

    def to_dict(self):
        return asdict(self)


_RULES = [
    "invalid_event_time",
    "invalid_event_type",
    "missing_product_id",
    "missing_user_session",
    "negative_price",
    "missing_price_on_transaction_event",
    "duplicate_row",
]


def run_quality_gate(bronze_df: DataFrame) -> Tuple[DataFrame, DataFrame, DQSummary]:
    total_rows = bronze_df.count()

    checked = bronze_df.withColumn(
        "_ts_parsed", to_timestamp(col("event_time"), "yyyy-MM-dd HH:mm:ss 'UTC'")
    )

    failed_flags = (
        checked.withColumn(
            "invalid_event_time", col("_ts_parsed").isNull()
        )
        .withColumn(
            "invalid_event_type",
            ~col("event_type").isin(list(VALID_EVENT_TYPES)),
        )
        .withColumn("missing_product_id", col("product_id").isNull())
        .withColumn(
            "missing_user_session",
            col("user_session").isNull() | (col("user_session") == ""),
        )
        .withColumn(
            "negative_price", (col("price").isNotNull()) & (col("price") < 0)
        )
        .withColumn(
            "missing_price_on_transaction_event",
            col("event_type").isin(["cart", "purchase"]) & col("price").isNull(),
        )
    )

    # exact-duplicate detection across all source columns
    dup_key_cols = [
        "event_time",
        "event_type",
        "product_id",
        "user_id",
        "user_session",
        "price",
    ]
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number

    w = Window.partitionBy(*dup_key_cols).orderBy(lit(1))
    failed_flags = failed_flags.withColumn(
        "_rn", row_number().over(w)
    ).withColumn("duplicate_row", col("_rn") > 1)

    rule_cols = _RULES
    failed_flags = failed_flags.withColumn(
        "_failed_rules",
        array_except(
            array(*[when(col(r), lit(r)) for r in rule_cols]),
            array(lit(None).cast("string")),
        ),
    ).withColumn("_is_clean", size(col("_failed_rules")) == 0)

    clean_df = failed_flags.filter(col("_is_clean")).drop(
        *rule_cols, "_ts_parsed", "_rn", "_failed_rules", "_is_clean"
    )

    quarantined_df = (
        failed_flags.filter(~col("_is_clean"))
        .withColumn("dq_failure_reasons", concat_ws(",", col("_failed_rules")))
        .drop(*rule_cols, "_ts_parsed", "_rn", "_failed_rules", "_is_clean")
    )

    clean_rows = clean_df.count()
    quarantined_rows = total_rows - clean_rows

    failures_by_rule = {}
    for r in rule_cols:
        failures_by_rule[r] = failed_flags.filter(col(r)).count()

    summary = DQSummary(
        total_rows=total_rows,
        clean_rows=clean_rows,
        quarantined_rows=quarantined_rows,
        failures_by_rule=failures_by_rule,
    )
    return clean_df, quarantined_df, summary
