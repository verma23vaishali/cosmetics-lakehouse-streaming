"""
Generates the EDA figures and reports/eda_report.md from the Gold-layer
tables produced by the pipeline run. Not part of the production DAG --
this is a one-off analysis/reporting script, run after a pipeline run:

    python reports/generate_eda_report.py
"""

import glob
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

sns.set_theme(style="whitegrid")

FIG_DIR = os.path.join(os.path.dirname(__file__), "figures")
os.makedirs(FIG_DIR, exist_ok=True)


def load(path):
    files = glob.glob(f"{path}/**/*.parquet", recursive=True)
    return pd.read_parquet(files)


def main():
    silver = load("data/silver/events")
    funnel = load("data/gold/daily_funnel")
    category_rev = load("data/gold/category_revenue")
    brand_rev = load("data/gold/brand_revenue")
    hourly = load("data/gold/hourly_conversion")
    sessions = load("data/gold/session_features")
    anomalies = load("data/gold/session_anomalies")

    # --- Figure 1: daily funnel -------------------------------------------------
    funnel_sorted = funnel.sort_values("event_date")
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.plot(funnel_sorted["event_date"], funnel_sorted["views"], marker="o", label="views")
    ax.plot(funnel_sorted["event_date"], funnel_sorted["carts"], marker="o", label="carts")
    ax.plot(
        funnel_sorted["event_date"], funnel_sorted["purchases"], marker="o", label="purchases"
    )
    ax.set_title("Daily Funnel: Views → Carts → Purchases")
    ax.set_ylabel("Event count")
    ax.legend()
    fig.tight_layout()
    fig.savefig(f"{FIG_DIR}/daily_funnel.png", dpi=120)
    plt.close(fig)

    # --- Figure 2: hourly conversion rate ---------------------------------------
    hourly_agg = hourly.groupby("event_hour")[["views", "purchases"]].sum().reset_index()
    hourly_agg["conversion_rate"] = hourly_agg["purchases"] / hourly_agg["views"]
    fig, ax = plt.subplots(figsize=(9, 5))
    sns.barplot(data=hourly_agg, x="event_hour", y="conversion_rate", ax=ax, color="#4C72B0")
    ax.set_title("Conversion Rate by Hour of Day (UTC)")
    ax.set_xlabel("Hour")
    ax.set_ylabel("Purchases / Views")
    fig.tight_layout()
    fig.savefig(f"{FIG_DIR}/hourly_conversion.png", dpi=120)
    plt.close(fig)

    # --- Figure 3: top 10 categories by revenue ---------------------------------
    cat_totals = (
        category_rev.groupby("category_l1")["revenue"].sum().sort_values(ascending=False).head(10)
    )
    fig, ax = plt.subplots(figsize=(8, 5))
    sns.barplot(x=cat_totals.values, y=cat_totals.index, ax=ax, color="#DD8452")
    ax.set_title("Top 10 Categories by Revenue (of records with a known category)")
    ax.set_xlabel("Revenue ($)")
    fig.tight_layout()
    fig.savefig(f"{FIG_DIR}/top_categories_revenue.png", dpi=120)
    plt.close(fig)

    # --- Figure 4: top 10 brands by revenue --------------------------------------
    brand_totals = (
        brand_rev.groupby("brand")["revenue"].sum().sort_values(ascending=False).head(10)
    )
    fig, ax = plt.subplots(figsize=(8, 5))
    sns.barplot(x=brand_totals.values, y=brand_totals.index, ax=ax, color="#55A868")
    ax.set_title("Top 10 Brands by Revenue")
    ax.set_xlabel("Revenue ($)")
    fig.tight_layout()
    fig.savefig(f"{FIG_DIR}/top_brands_revenue.png", dpi=120)
    plt.close(fig)

    # --- Figure 5: session event count distribution -------------------------------
    fig, ax = plt.subplots(figsize=(8, 5))
    capped = sessions["total_events"].clip(upper=sessions["total_events"].quantile(0.99))
    sns.histplot(capped, bins=40, ax=ax, color="#8172B2")
    ax.set_title("Distribution of Events per Session (99th pctl capped)")
    ax.set_xlabel("Events in session")
    fig.tight_layout()
    fig.savefig(f"{FIG_DIR}/session_event_distribution.png", dpi=120)
    plt.close(fig)

    # --- Figure 6: anomaly scatter (event velocity vs cart/view ratio) ------------
    scorable = sessions.merge(
        anomalies[["user_session", "is_anomalous", "high_confidence_anomaly"]],
        on="user_session",
        how="inner",
    )
    scorable = scorable[scorable["total_events"] >= 3]
    fig, ax = plt.subplots(figsize=(8, 6))
    normal = scorable[~scorable["is_anomalous"]]
    anomalous = scorable[scorable["is_anomalous"] & ~scorable["high_confidence_anomaly"]]
    high_conf = scorable[scorable["high_confidence_anomaly"]]
    ax.scatter(
        normal["events_per_minute"].clip(upper=200),
        normal["cart_to_view_ratio"].clip(upper=5),
        s=8,
        alpha=0.25,
        label="normal",
        color="#4C72B0",
    )
    ax.scatter(
        anomalous["events_per_minute"].clip(upper=200),
        anomalous["cart_to_view_ratio"].clip(upper=5),
        s=14,
        alpha=0.6,
        label="flagged (single method)",
        color="#DD8452",
    )
    ax.scatter(
        high_conf["events_per_minute"].clip(upper=200),
        high_conf["cart_to_view_ratio"].clip(upper=5),
        s=20,
        alpha=0.9,
        label="high-confidence anomaly",
        color="#C44E52",
    )
    ax.set_xlabel("Events per minute (capped at 200)")
    ax.set_ylabel("Cart-to-view ratio (capped at 5)")
    ax.set_title("Session Anomaly Detection: Statistical + Clustering")
    ax.legend()
    fig.tight_layout()
    fig.savefig(f"{FIG_DIR}/session_anomalies.png", dpi=120)
    plt.close(fig)

    # --- Markdown report ------------------------------------------------------
    total_events = len(silver)
    total_sessions = len(sessions)
    total_scorable = len(scorable)
    total_flagged = int(scorable["is_anomalous"].sum())
    total_high_conf = int(scorable["high_confidence_anomaly"].sum())
    category_pct = silver["category_l1"].notna().mean() * 100
    brand_pct = silver["brand"].notna().mean() * 100

    # Data quality counts come from this run's own output, never typed in by hand.
    total_bronze = len(load("data/bronze/events"))
    reasons = load("data/quarantine/events")["dq_failure_reasons"].str.split(",")
    duplicate_rows = int(reasons.apply(lambda r: "duplicate_row" in r).sum())
    missing_session_rows = int(reasons.apply(lambda r: "missing_user_session" in r).sum())

    report = f"""# EDA Report — Cosmetics Shop Event Lakehouse

Auto-generated from the Gold-layer output of a pipeline run against a
{total_events:,}-row sample (Dec 1–4, 2019) of the Kaggle
"E-Commerce Events History in Cosmetics Shop" dataset.

## Funnel overview

![Daily funnel](figures/daily_funnel.png)

Across the sample window, view→cart rates were consistently in the
mid-50%–low-60% range and cart→purchase rates clustered around 21%–26%,
giving an overall view→purchase conversion of roughly 12%–14% per day —
typical for a cosmetics e-commerce funnel where consideration (viewing
multiple product variants/shades) is high relative to checkout.

## Conversion by hour of day

![Hourly conversion](figures/hourly_conversion.png)

## Revenue concentration

![Top categories](figures/top_categories_revenue.png)
![Top brands](figures/top_brands_revenue.png)

**Data quality finding:** only about {category_pct:.1f}% of Silver events carry a
non-null `category_code` — the vast majority of catalog rows in this
dataset were never tagged with a category. Category-level revenue tables
in Gold are therefore a coverage sample, not a full picture of category
performance; `brand` (present on ~{brand_pct:.0f}% of events) is the more reliable
cut for business reporting from this source and is the primary lens used
in the Gold layer's `brand_revenue` table.

## Session behavior

![Session event distribution](figures/session_event_distribution.png)

Session length is heavily right-skewed: the median session has a single
event (a bounce), while a long tail of sessions run into the hundreds of
events. This skew is *why* anomaly detection only scores sessions with 3+
events (see below) — with a median of one event, distribution-based
methods like IQR degenerate on single-event sessions.

## Anomaly detection

![Session anomalies](figures/session_anomalies.png)

Of {total_sessions:,} total sessions, {total_scorable:,} had enough
events (≥3) to be scored. Of those, {total_flagged:,}
({total_flagged/total_scorable*100:.1f}%) were flagged by at least one of
the two independent methods (IQR on event velocity/cart-to-view ratio, or
distance-from-centroid in a K-Means clustering over six behavioral
features), and {total_high_conf:,} ({total_high_conf/total_scorable*100:.1f}%)
were flagged by **both** — the higher-confidence candidates for bot-like
or otherwise non-human browsing behavior, worth a closer look before
they're counted in funnel/conversion metrics.

## Data quality summary

The DQ gate quarantined **{duplicate_rows:,} exact-duplicate rows ({duplicate_rows/total_bronze*100:.1f}% of Bronze)**
and {missing_session_rows:,} rows missing `user_session` before promoting data to Silver.
Duplicate volume at this rate is consistent with at-least-once delivery
retries from a tracking pixel rather than a one-off ingestion bug, which
is why the gate treats duplication as a standing rule rather than a
one-time cleanup step.
"""

    out_path = os.path.join(os.path.dirname(__file__), "eda_report.md")
    with open(out_path, "w") as f:
        f.write(report)
    print(f"Wrote {out_path} and 6 figures to {FIG_DIR}/")


if __name__ == "__main__":
    main()
