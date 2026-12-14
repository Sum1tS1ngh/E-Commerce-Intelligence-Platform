# 4 · Gold Layer — 10 tables, and why exactly 10

The Gold layer (`ecommerce_analytics.gold`) is a **star schema**: business-ready, fully typed, keyed by surrogate keys, validated by 28 automated checks. It is the single source of truth for every metric on the dashboard.

---

## 4.1 Why a star schema (and why 10 tables)

Gold has **4 fact tables + 5 dimension tables + 1 validation table = 10**. The reason for exactly this shape:

* **Olist's four event streams have different grains** — one row per order item, one per order, one per payment sequence, one per review. If they were merged into one wide table, joining payments or reviews to order items would **multiply rows** (fan-out) and every revenue number would be wrong. So each grain gets its own fact table.
* **Conformed dimensions** (customer, product, seller, location, calendar) are shared by all facts, so every fact can be cut by the same filters and joined to the same labels without re-storing them.
* The **validation table** (`gold_validation_results`) is the automated proof that Gold matches Silver exactly — anyone can query it instead of trusting documentation.

```text
                          ┌────────────────────┐
                          │    dim_customer    │ 99,441
                          │ (nested location)  │
                          └─────────┬──────────┘
                            ┌──────┴───────┐
 ┌───────────────┐  ┌────────▼─────────┐ ┌─▼─────────────┐ ┌──────────────┐ ┌────────────────┐
 │  dim_product  │  │    fact_sales    │ │   dim_seller   │ │ dim_location  │ │  dim_calendar  │
 │   32,951      │──│  112,650 rows    │─│     3,095      │ │    19,015     │ │    1,096       │
 │ category EN,  │  │ order-item grain  │ │                │ │ modal city/    │ │ 2016-01-01 →   │
 │ size/weight/v │  │ price, freight,  │ │                │ │ state per zip, │ │ 2018-12-31,    │
 │ olume         │  │ item_total       │ │                │ │ mean lat/lng   │ │ weekday ISO     │
 └───────────────┘  └────────┬─────────┘ └────────────────┘ └────────────────┘ └────────┬───────┘
                             │                                                  ┌──────────┘
              ┌──────────────┼──────────────────────────────────────────────┐ │
              ▼              ▼                              ▼                 ▼ ▼
     ┌───────────────┐ ┌───────────────┐        ┌───────────────┐ ┌─────────────────┐
     │  fact_orders  │ │ fact_payments │        │ fact_reviews  │  │  (all facts      │
     │   99,441      │ │   103,886     │        │   99,223      │ │  join dim_customer│
     │ order grain   │ │ (order_id,    │        │ review grain, │ │  → location;      │
     │ status, dates,│ │ payment_seq)  │        │ PK (review_id,│ │  payments/reviews │
     │ delivery days,│ │ value, type,  │        │ order_id)     │ │  also join       │
     │ delay, late   │ │ installments  │        │ score 1–5     │  │  dim_calendar)   │
     └───────────────┘ └───────────────┘        └───────────────┘ └─────────────────┘

              ┌───────────────────────────────────────┐
              │      gold_validation_results           │ 28 checks — all PASS
              │ (row reconciliation, PK, FK, KPI match) │ queryable table
              └───────────────────────────────────────┘
```

---

## 4.2 The 10 tables — one line each

| # | Table | Rows | Grain / what it holds |
| --- | --- | --- | --- |
| 1 | `dim_customer` | 99,441 | one per order-linked customer; `customer_unique_id` reserved (100% NULL — no source); 49,442 rows lack city/zip; unreliable Salesforce state/country kept raw, never promoted |
| 2 | `dim_product` | 32,951 | product_id, English category (623 NULL → "Uncategorized" downstream), weight, dimensions, derived `volume_cm3` |
| 3 | `dim_seller` | 3,095 | one per seller, joined to location via zip prefix |
| 4 | `dim_location` | 19,015 | one per zip-code prefix: **modal city/state**, mean lat/lng, `is_multi_city` (8,555 prefixes) — fixes geolocation's one-zip-many-cities problem |
| 5 | `dim_calendar` | 1,096 | generated 2016-01-01 → 2018-12-31; `date_key` = yyyymmdd int; weekday ISO (Mon=1..Sun=7) |
| 6 | `fact_sales` | 112,650 | order-item grain; price, freight_value, `item_total = price + freight`; FKs to customer/product/seller keys |
| 7 | `fact_orders` | 99,441 | order grain; status, purchase/approval/delivery timestamps, `actual/estimated delivery days`, `delivery_delay_days`, `is_late_delivery`, status flags |
| 8 | `fact_payments` | 103,886 | grain (order_id, payment_sequential); payment_value, type, installments (0 preserved) |
| 9 | `fact_reviews` | 99,223 | grain review record, PK (review_id, order_id); score 1–5, timestamps (91 NULL creation) |
| 10 | `gold_validation_results` | 28 | automated checks: row reconciliation Bronze↔Silver↔Gold, PK uniqueness, FK integrity, KPI cross-checks — all PASS |

### Surrogate keys

Every dimension and every fact uses **xxhash64(business key)** surrogate keys (NULL business key → NULL key, never a wrong hash). Joins between facts and dims are cheap integer-hash joins instead of long string comparisons.

---

## 4.3 Example — star-join query (how Gold is meant to be queried)

> Monthly revenue by English product category and customer state, straight from the star schema:

```sql
SELECT COALESCE(c.location.state, 'Unknown')                        AS customer_state,
       COALESCE(p.product_category_name_english, 'Uncategorized')   AS category,
       DATE_TRUNC('month', f.order_purchase_timestamp)              AS purchase_month,
       SUM(f.price)                                                AS merchandise_revenue,
       SUM(f.freight_value)                                        AS freight_revenue,
       COUNT(DISTINCT f.order_id)                                  AS orders
FROM   ecommerce_analytics.gold.fact_sales f
JOIN   ecommerce_analytics.gold.dim_product  p ON f.product_key  = p.product_key
JOIN   ecommerce_analytics.gold.dim_seller   s ON f.seller_key   = s.seller_key
JOIN   ecommerce_analytics.gold.dim_customer c ON f.customer_key = c.customer_key
LEFT JOIN ecommerce_analytics.gold.dim_location l ON c.location_key = l.location_key
WHERE  YEAR(f.order_purchase_timestamp) = 2017
GROUP BY COALESCE(c.location.state, 'Unknown'),
         COALESCE(p.product_category_name_english, 'Uncategorized'),
         DATE_TRUNC('month', f.order_purchase_timestamp)
ORDER BY merchandise_revenue DESC;
```

### Verified Gold anchors (reconciled against Silver, exact match)

| Metric | Value |
| --- | --- |
| Merchandise revenue `SUM(price)` | 13,591,643.70 BRL |
| Freight revenue | 2,251,909.54 BRL |
| Item total (merch + freight) | 15,843,553.24 BRL |
| Total payment value | 16,008,872.12 BRL |
| Delivered orders (confirmed) | 96,470 |
| Late deliveries | 6,534 |
| Average delivery time | 12.50 days |
| Average delivery delay | −11.88 days (early) |
| Average review score | 4.0864 |

---

## 4.4 Known data quirks (preserved, never fabricated)

* 2,965 orders have no delivery timestamp (8 of them have status `delivered`) — kept NULL, flagged as **missing data**, never counted as failures. Note: Gold's `is_late_delivery` is `false` (not NULL) for all of them, so it must never be used alone as an on-time numerator (this trap drove the semantic layer's design).
* 160 orders lack approval timestamps; 91 reviews lack creation timestamps.
* 775 orders have no sales items; 769 orders have no review; 1 order has no payment.
* 6 canceled-status orders carry delivery timestamps (delivered then canceled).

Next: the semantic layer defines the business metrics over these tables — see [05-README-Semantic-Layer-Metric-Views.md](#file-1426345317376387).
