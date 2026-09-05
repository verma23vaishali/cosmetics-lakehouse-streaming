"""
Anomaly detection on session-level behavior, using two independent methods
the same way the standalone Financial Anomaly Detection Engine project does:

  1. Statistical (IQR): flags sessions with an extreme events_per_minute
     (event velocity) or an extreme distinct_products-to-total_events ratio.
     Click-stream bot traffic and scraper sessions show up here as sessions
     firing far more events per minute than any human browsing session does.

  2. Clustering (K-Means): standardizes a wider feature set and fits k-means,
     then flags sessions far (in standardized distance) from their assigned
     cluster centroid as behaviorally atypical -- catches patterns the
     single-variable IQR rule misses (e.g. a session with a normal event
     rate but an implausible cart/view/purchase pattern).

A session flagged by *either* method is labeled anomalous; sessions flagged
by *both* are the highest-confidence candidates and reported separately.
This intentionally runs on the aggregated session_features table (one row
per session, typically a few hundred thousand rows even over millions of raw
events) so it's cheap enough to fit in local pandas/scikit-learn memory --
Spark did the heavy lifting getting here.

Usage:
    python -m src.ml.anomaly_detection
"""

import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler

from src.utils.spark_session import get_spark
from src.features.session_features import SESSION_FEATURES_PATH
from src.utils.schema import TABLE_FORMAT

ANOMALY_OUTPUT_PATH = "data/gold/session_anomalies"

IQR_COLUMNS = ["events_per_minute", "cart_to_view_ratio"]
CLUSTER_FEATURE_COLUMNS = [
    "total_events",
    "distinct_products",
    "session_duration_sec",
    "events_per_minute",
    "cart_to_view_ratio",
    "abandonment_ratio",
]


def _iqr_flags(df: pd.DataFrame, columns: list) -> pd.Series:
    flags = pd.Series(False, index=df.index)
    for c in columns:
        q1, q3 = df[c].quantile(0.25), df[c].quantile(0.75)
        iqr = q3 - q1
        lower, upper = q1 - 3.0 * iqr, q3 + 3.0 * iqr
        flags = flags | (df[c] < lower) | (df[c] > upper)
    return flags


def _kmeans_flags(df: pd.DataFrame, columns: list, k: int = 6, z_thresh: float = 3.0):
    X = df[columns].fillna(0.0).to_numpy()
    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    n_clusters = min(k, max(2, len(df) // 200))
    model = KMeans(n_clusters=n_clusters, n_init=10, random_state=42)
    labels = model.fit_predict(X_scaled)
    centroids = model.cluster_centers_[labels]
    dist = np.linalg.norm(X_scaled - centroids, axis=1)

    dist_mean, dist_std = dist.mean(), dist.std() or 1.0
    z = (dist - dist_mean) / dist_std
    return pd.Series(z > z_thresh, index=df.index), pd.Series(labels, index=df.index)


MIN_EVENTS_FOR_SCORING = 3


def run() -> dict:
    spark = get_spark("cosmetics-anomaly-detection")
    features_sdf = spark.read.format(TABLE_FORMAT).load(SESSION_FEATURES_PATH)
    df = features_sdf.toPandas()

    # A session with 1-2 events is a bounce, not a behavior pattern -- there
    # isn't enough signal to call it "atypical" vs. just short. More
    # concretely: over half of this sample's sessions have exactly one
    # event, which collapses cart_to_view_ratio's interquartile range to
    # zero and would make IQR flag *any* nonzero ratio as an outlier. Score
    # only sessions with enough events to have a real behavioral signature;
    # everything else is left unflagged rather than mislabeled.
    scorable = df["total_events"] >= MIN_EVENTS_FOR_SCORING
    df["flag_statistical"] = False
    df["flag_cluster"] = False
    df["cluster_id"] = -1

    scored = df.loc[scorable].copy()
    scored["flag_statistical"] = _iqr_flags(scored, IQR_COLUMNS)
    cluster_flags, cluster_ids = _kmeans_flags(scored, CLUSTER_FEATURE_COLUMNS)
    scored["flag_cluster"] = cluster_flags
    scored["cluster_id"] = cluster_ids

    df.loc[scorable, "flag_statistical"] = scored["flag_statistical"]
    df.loc[scorable, "flag_cluster"] = scored["flag_cluster"]
    df.loc[scorable, "cluster_id"] = scored["cluster_id"]

    df["is_anomalous"] = df["flag_statistical"] | df["flag_cluster"]
    df["high_confidence_anomaly"] = df["flag_statistical"] & df["flag_cluster"]

    summary = {
        "total_sessions": int(len(df)),
        "scorable_sessions": int(scorable.sum()),
        "flagged_statistical": int(df["flag_statistical"].sum()),
        "flagged_cluster": int(df["flag_cluster"].sum()),
        "flagged_any_method": int(df["is_anomalous"].sum()),
        "flagged_high_confidence": int(df["high_confidence_anomaly"].sum()),
    }

    out_sdf = spark.createDataFrame(df)
    out_sdf.write.format(TABLE_FORMAT).mode("overwrite").save(ANOMALY_OUTPUT_PATH)

    print(f"[anomaly-detection] {summary}")
    return summary


if __name__ == "__main__":
    run()
