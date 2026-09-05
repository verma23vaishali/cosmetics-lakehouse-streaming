# EDA Report — Cosmetics Shop Event Lakehouse

Auto-generated from the Gold-layer output of a pipeline run against a
425,482-row sample (Dec 1–4, 2019) of the Kaggle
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

**Data quality finding:** only about 1.8% of Silver events carry a
non-null `category_code` — the vast majority of catalog rows in this
dataset were never tagged with a category. Category-level revenue tables
in Gold are therefore a coverage sample, not a full picture of category
performance; `brand` (present on ~57% of events) is the more reliable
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

Of 103,071 total sessions, 24,534 had enough
events (≥3) to be scored. Of those, 2,737
(11.2%) were flagged by at least one of
the two independent methods (IQR on event velocity/cart-to-view ratio, or
distance-from-centroid in a K-Means clustering over six behavioral
features), and 230 (0.9%)
were flagged by **both** — the higher-confidence candidates for bot-like
or otherwise non-human browsing behavior, worth a closer look before
they're counted in funnel/conversion metrics.

## Data quality summary

The DQ gate quarantined **24,413 exact-duplicate rows (5.4% of Bronze)**
and 118 rows missing `user_session` before promoting data to Silver.
Duplicate volume at this rate is consistent with at-least-once delivery
retries from a tracking pixel rather than a one-off ingestion bug, which
is why the gate treats duplication as a standing rule rather than a
one-time cleanup step.
