# 5 · Semantic Layer — `ecommerce_analytics.semantic` and the 6 metric views

The semantic layer is where **business metrics get one single, governed definition**. It sits between the Gold star schema and the dashboard, so every KPI on every page is computed the same way every time.

---

## 5.1 What a metric view is (30-second primer)

A **Unity Catalog metric view** is a special kind of view that separates:

* **Dimensions** — the things you group and filter by (Category, State, Month…), and
* **Measures** — the aggregations (SUM, COUNT, AVG, ratios) that always recompute correctly for whatever grouping you choose,

so you never write GROUP BY logic again, and the same measure can't be defined two ways. All 6 views are **composable**: some measures are built from other measures with `MEASURE(...)`.

---

## 5.2 Why exactly 6 metric views — one per fact grain

The platform has **4 Gold facts, each with a different grain**, and a metric view must never join across grains (it would fan out rows and multiply revenue). Payments and reviews were split into two views because their grains differ from each other and from the items/orders views. The result — 6 views, one per analytical subject:

| # | Metric view | Gold source | Grain (one row =) | Dimensions | Measures |
| --- | --- | --- | --- | --- | --- |
| 1 | `mv_sales_analytics` | `fact_sales` | order item (order_id, order_item_id) — 112,650 | 9 | 8 |
| 2 | `mv_customer_analytics` | `fact_sales` + customer/location | order item | 7 | 4 |
| 3 | `mv_product_analytics` | `fact_sales` + product/seller dims | order item | 12 | 7 |
| 4 | `mv_order_analytics` | `fact_orders` + customer/location | order (order_id) — 99,441 | 13 | 9 |
| 5 | `mv_payment_analytics` | `fact_payments` + customer/calendar | payment (order_id, payment_sequential) — 103,886 | 9 | 6 |
| 6 | `mv_review_analytics` | `fact_reviews` + customer/calendar | review record — 99,223 | 7 | 9 |

**Totals: 6 views · 57 dimensions · 43 measures.** Each measure was validated with independent SQL and matches Gold byte-for-byte.

---

## 5.3 How to SEE each metric view yourself

**Option 1 — Catalog Explorer (UI, no code):**
1. Go to **Catalog** → `ecommerce_analytics` → schema `semantic`
2. Click any `mv_*` view → the **Columns** tab shows every dimension/measure with its expression and comment

**Option 2 — SQL (get the full definition as code):**

```sql
-- This returns the complete YAML definition of any metric view:
SHOW CREATE TABLE ecommerce_analytics.semantic.mv_sales_analytics;
-- (also works: mv_customer_analytics, mv_product_analytics, mv_order_analytics,
--             mv_payment_analytics, mv_review_analytics)
```

**Option 3 — Query it (dimensions are columns, measures need MEASURE()):**

```sql
-- Monthly revenue trend: group by a DIMENSION, aggregate MEASURES
SELECT `Order Month`, MEASURE(`Total Merchandise Revenue`) AS revenue
FROM   ecommerce_analytics.semantic.mv_sales_analytics
GROUP BY `Order Month`
ORDER BY `Order Month`;
```

---

## 5.4 mv_sales_analytics — what it does

Sales & revenue over the order-item fact. Joins `dim_product`, `dim_seller`, `dim_customer` (with **nested** `dim_location`). The three revenue measures and the three averages are defined so multi-item orders are never counted twice (AOV = gross ÷ DISTINCT orders). Payments and reviews are deliberately **not** joined, so item revenue can never be multiplied.

| Dimensions (9) | Measures (8) |
| --- | --- |
| Order Date · Order Month · Order Year · Product Category (NULL→Uncategorized) · Product · Seller · Customer City · Customer State · Order Status | Total Merchandise Revenue `SUM(price)` · Total Freight Revenue `SUM(freight_value)` · Gross Item Value (merch+freight via MEASURE) · Total Order Items `COUNT(*)` · Distinct Orders `COUNT(DISTINCT order_id)` · Average Order Value · Average Item Value · Average Freight Value |

<details>
<summary><b>Full metric view code (click to expand)</b></summary>

```yaml
version: 1.1
source: ecommerce_analytics.gold.fact_sales
joins:
  - name: product
    source: ecommerce_analytics.gold.dim_product
    "on": source.product_key = product.product_key
    rely: { at_most_one_match: true }
  - name: seller
    source: ecommerce_analytics.gold.dim_seller
    "on": source.seller_key = seller.seller_key
    rely: { at_most_one_match: true }
  - name: customer
    source: ecommerce_analytics.gold.dim_customer
    "on": source.customer_key = customer.customer_key
    joins:
      - name: location
        source: ecommerce_analytics.gold.dim_location
        "on": customer.location_key = location.location_key
        rely: { at_most_one_match: true }
    rely: { at_most_one_match: true }

dimensions:
  - name: Order Date
    expr: "DATE_TRUNC('day', order_purchase_timestamp)"
    format: { type: date, date_format: year_month_day }
  - name: Order Month
    expr: "DATE_TRUNC('month', order_purchase_timestamp)"
    format: { type: date, date_format: locale_short_month }
    synonyms: [month]
  - name: Order Year
    expr: YEAR(order_purchase_timestamp)
  - name: Product Category
    expr: "COALESCE(product.product_category_name_english, 'Uncategorized')"
    synonyms: [category]
  - name: Product
    expr: product.product_id
  - name: Seller
    expr: seller.seller_id
  - name: Customer City
    expr: "COALESCE(customer.customer_city, customer.location.city, 'Unknown')"
    synonyms: [city]
  - name: Customer State
    expr: "COALESCE(customer.location.state, 'Unknown')"
    synonyms: [state, region]
  - name: Order Status
    expr: order_status

measures:
  - name: Total Merchandise Revenue
    expr: SUM(price)
    format: { type: currency, currency_code: BRL, abbreviation: compact }
  - name: Total Freight Revenue
    expr: SUM(freight_value)
    format: { type: currency, currency_code: BRL, abbreviation: compact }
  - name: Gross Item Value
    expr: MEASURE(`Total Merchandise Revenue`) + MEASURE(`Total Freight Revenue`)
  - name: Total Order Items
    expr: COUNT(*)
  - name: Distinct Orders
    expr: COUNT(DISTINCT order_id)
  - name: Average Order Value
    expr: MEASURE(`Gross Item Value`) / MEASURE(`Distinct Orders`)
  - name: Average Item Value
    expr: MEASURE(`Total Merchandise Revenue`) / MEASURE(`Total Order Items`)
  - name: Average Freight Value
    expr: MEASURE(`Total Freight Revenue`) / MEASURE(`Total Order Items`)
```

</details>

---

## 5.5 mv_customer_analytics — what it does

Customer purchasing intelligence over the same order-item fact, joined to `dim_customer` → `dim_location`. **Important limitation, built into the view's comments:** `customer_unique_id` is 100% NULL in Gold and `customer_id` is strictly 1:1 with orders, so every measure counts **order-linked customer records, not unique individuals** — repeat/retention/LTV metrics are intentionally **not** defined because they cannot be computed from this data.

| Dimensions (7) | Measures (4) |
| --- | --- |
| Customer ID · Customer City · Customer State · Purchase Date · Purchase Month · Purchase Year · Order Status | Total Customer Records `COUNT(DISTINCT customer_id)` · Total Orders `COUNT(DISTINCT order_id)` · Total Customer Revenue `SUM(price)+SUM(freight_value)` · Average Customer Spending (revenue ÷ records = AOV under current data) |

<details>
<summary><b>Full metric view code (click to expand)</b></summary>

```yaml
version: 1.1
source: ecommerce_analytics.gold.fact_sales
joins:
  - name: customer
    source: ecommerce_analytics.gold.dim_customer
    "on": source.customer_key = customer.customer_key
    joins:
      - name: location
        source: ecommerce_analytics.gold.dim_location
        "on": customer.location_key = location.location_key
        rely: { at_most_one_match: true }
    rely: { at_most_one_match: true }

dimensions:
  - name: Customer ID
    expr: customer_id
  - name: Customer City
    expr: "COALESCE(customer.customer_city, customer.location.city, 'Unknown')"
    synonyms: [city]
  - name: Customer State
    expr: "COALESCE(customer.location.state, 'Unknown')"
    synonyms: [state, region]
  - name: Purchase Date
    expr: "DATE_TRUNC('day', order_purchase_timestamp)"
  - name: Purchase Month
    expr: "DATE_TRUNC('month', order_purchase_timestamp)"
  - name: Purchase Year
    expr: YEAR(order_purchase_timestamp)
  - name: Order Status
    expr: order_status

measures:
  - name: Total Customer Records
    expr: COUNT(DISTINCT customer_id)
  - name: Total Orders
    expr: COUNT(DISTINCT order_id)
  - name: Total Customer Revenue
    expr: SUM(price) + SUM(freight_value)
    format: { type: currency, currency_code: BRL, abbreviation: compact }
  - name: Average Customer Spending
    expr: MEASURE(`Total Customer Revenue`) / MEASURE(`Total Customer Records`)
```

</details>

---

## 5.6 mv_product_analytics — what it does

Product & category performance, joined to `dim_product` + `dim_seller` (note: join aliases are `product_dim`/`seller_dim` — a naming rule so a dimension named `Product` never collides with a join alias). Its signature feature is **Revenue Contribution with a fixed denominator**: `SUM(price) OVER ()` is exposed as the dimension `All Products Merchandise Revenue`, so each product's share stays the **global** share even when the dashboard filters rows (verified: filtering to 2 categories does not change their shares).

| Dimensions (12) | Measures (7) |
| --- | --- |
| Product · Product Category · Seller · Product Weight · Product Length · Product Height · Product Width · Product Volume · Purchase Date · Purchase Month · Purchase Year · All Products Merchandise Revenue (fixed-LOD denominator, `SUM(price) OVER ()`) | Total Units Sold `COUNT(*)` · Total Merchandise Revenue · Total Freight Revenue · Total Product Revenue Including Freight · Average Selling Price (freight excluded) · Distinct Products Sold · Revenue Contribution (share of global total) |

<details>
<summary><b>Full metric view code (click to expand)</b></summary>

```yaml
version: 1.1
source: ecommerce_analytics.gold.fact_sales
joins:
  - name: product_dim
    source: ecommerce_analytics.gold.dim_product
    "on": source.product_key = product_dim.product_key
    rely: { at_most_one_match: true }
  - name: seller_dim
    source: ecommerce_analytics.gold.dim_seller
    "on": source.seller_key = seller_dim.seller_key
    rely: { at_most_one_match: true }

dimensions:
  - name: Product
    expr: product_dim.product_id
  - name: Product Category
    expr: "COALESCE(product_dim.product_category_name_english, 'Uncategorized')"
  - name: Seller
    expr: seller_dim.seller_id
  - name: Product Weight
    expr: product_dim.product_weight_g
  - name: Product Length
    expr: product_dim.product_length_cm
  - name: Product Height
    expr: product_dim.product_height_cm
  - name: Product Width
    expr: product_dim.product_width_cm
  - name: Product Volume
    expr: product_dim.product_volume_cm3
  - name: Purchase Date
    expr: "DATE_TRUNC('day', order_purchase_timestamp)"
  - name: Purchase Month
    expr: "DATE_TRUNC('month', order_purchase_timestamp)"
  - name: Purchase Year
    expr: YEAR(order_purchase_timestamp)
  - name: All Products Merchandise Revenue
    expr: SUM(price) OVER ()          # fixed global denominator (Fixed LOD)

measures:
  - name: Total Units Sold
    expr: COUNT(*)
  - name: Total Merchandise Revenue
    expr: SUM(price)
  - name: Total Freight Revenue
    expr: SUM(freight_value)
  - name: Total Product Revenue Including Freight
    expr: SUM(price) + SUM(freight_value)
  - name: Average Selling Price
    expr: MEASURE(`Total Merchandise Revenue`) / MEASURE(`Total Units Sold`)
  - name: Distinct Products Sold
    expr: COUNT(DISTINCT product_id)
  - name: Revenue Contribution
    expr: MEASURE(`Total Merchandise Revenue`) / ANY_VALUE(`All Products Merchandise Revenue`)
    format: { type: percentage, decimal_places: { type: exact, places: 2 } }
```

</details>

---

## 5.7 mv_order_analytics — what it does

Order status, fulfilment and delivery over `fact_orders` (order grain). It handles the messiest data traps: **Delivered Orders** = delivered status **AND** a valid delivery timestamp (96,470 — the 8 delivered orders without timestamps are excluded); delivery KPIs use only the 96,476 orders with both timestamps; **On-Time %** counts `delay ≤ 0` over that valid population (0.932263) — never the raw `is_late_delivery` flag, which is `false` for the 2,965 no-data orders.

| Dimensions (13) | Measures (9) |
| --- | --- |
| Order ID · Order Status · Purchase Date/Month/Year · Approval Date/Month/Year · Delivered Carrier Date · Actual Delivery Date · Estimated Delivery Date · Customer City · Customer State | Total Orders `COUNT(*)` · Delivered Orders (FILTER status+timestamp) · Canceled Orders · Unavailable Orders · Average Delivery Time (12.50 d) · Average Estimated Delivery Time · Average Delivery Delay (−11.88 = early) · On-Time Delivery Percentage (93.23%) · Orders with Missing Delivery Timestamps (2,965) |

<details>
<summary><b>Full metric view code (click to expand)</b></summary>

```yaml
version: 1.1
source: ecommerce_analytics.gold.fact_orders
joins:
  - name: cust_dim
    source: ecommerce_analytics.gold.dim_customer
    "on": source.customer_key = cust_dim.customer_key
    joins:
      - name: loc_dim
        source: ecommerce_analytics.gold.dim_location
        "on": cust_dim.location_key = loc_dim.location_key
        rely: { at_most_one_match: true }
    rely: { at_most_one_match: true }

dimensions:
  - name: Order ID
    expr: order_id
  - name: Order Status
    expr: order_status
  - name: Purchase Date
    expr: "DATE_TRUNC('day', order_purchase_timestamp)"
  - name: Purchase Month
    expr: "DATE_TRUNC('month', order_purchase_timestamp)"
  - name: Purchase Year
    expr: YEAR(order_purchase_timestamp)
  - name: Approval Date
    expr: "DATE_TRUNC('day', order_approved_at)"      # NULL for 160 orders
  - name: Approval Month
    expr: "DATE_TRUNC('month', order_approved_at)"
  - name: Approval Year
    expr: YEAR(order_approved_at)
  - name: Delivered Carrier Date
    expr: "DATE_TRUNC('day', order_delivered_carrier_date)"
  - name: Actual Delivery Date
    expr: "DATE_TRUNC('day', order_delivered_customer_date)"  # NULL for 2,965
  - name: Estimated Delivery Date
    expr: "DATE_TRUNC('day', order_estimated_delivery_date)"
  - name: Customer City
    expr: "COALESCE(cust_dim.customer_city, cust_dim.loc_dim.city, 'Unknown')"
  - name: Customer State
    expr: "COALESCE(cust_dim.loc_dim.state, 'Unknown')"

measures:
  - name: Total Orders
    expr: COUNT(*)
  - name: Delivered Orders
    expr: COUNT(*) FILTER (WHERE order_status = 'delivered' AND order_delivered_customer_date IS NOT NULL)
  - name: Canceled Orders
    expr: COUNT(*) FILTER (WHERE order_status = 'canceled')
  - name: Unavailable Orders
    expr: COUNT(*) FILTER (WHERE order_status = 'unavailable')
  - name: Average Delivery Time
    expr: AVG(actual_delivery_days)
  - name: Average Estimated Delivery Time
    expr: AVG(estimated_delivery_days)
  - name: Average Delivery Delay
    expr: AVG(delivery_delay_days)          # negative = delivered early
  - name: On-Time Delivery Percentage
    expr: SUM(CASE WHEN delivery_delay_days <= 0 THEN 1 ELSE 0 END) / NULLIF(COUNT(delivery_delay_days), 0)
    format: { type: percentage, decimal_places: { type: exact, places: 2 } }
  - name: Orders with Missing Delivery Timestamps
    expr: COUNT(*) FILTER (WHERE order_delivered_customer_date IS NULL)
```

</details>

---

## 5.8 mv_payment_analytics — what it does

Payment behaviour over `fact_payments` (payment grain), joined to `dim_customer`→`dim_location` and `dim_calendar`. Two facts drive the design: there is **no payment timestamp** in the data, so date dimensions are labeled Purchase Date (inherited from the order) and never "Payment Date"; and payment value **differs structurally** from item revenue (includes freight, taxes, vouchers), so it is never compared row-for-row with sales. Includes its own fixed-denominator `Payment Value Contribution`.

| Dimensions (9) | Measures (6) |
| --- | --- |
| Payment Type · Payment Sequential · Payment Installments (0 preserved) · Purchase Date/Month/Year (order's date via dim_calendar) · Customer City · Customer State · All Payment Value (fixed-LOD denominator) | Total Payment Value 16,008,872.12 · Total Payment Records 103,886 · Distinct Orders with Payments 99,440 · Average Payment Value 154.10 · Average Installments 2.85 · Payment Value Contribution (global share) |

<details>
<summary><b>Full metric view code (click to expand)</b></summary>

```yaml
version: 1.1
source: ecommerce_analytics.gold.fact_payments
joins:
  - name: cust_dim
    source: ecommerce_analytics.gold.dim_customer
    "on": source.customer_key = cust_dim.customer_key
    joins:
      - name: loc_dim
        source: ecommerce_analytics.gold.dim_location
        "on": cust_dim.location_key = loc_dim.location_key
        rely: { at_most_one_match: true }
    rely: { at_most_one_match: true }
  - name: cal_dim
    source: ecommerce_analytics.gold.dim_calendar
    "on": source.purchase_date_key = cal_dim.date_key
    rely: { at_most_one_match: true }

dimensions:
  - name: Payment Type
    expr: payment_type
  - name: Payment Sequential
    expr: payment_sequential
  - name: Payment Installments
    expr: payment_installments
  - name: Purchase Date
    expr: "DATE_TRUNC('day', cal_dim.full_date)"   # order purchase date; NO payment timestamp exists
  - name: Purchase Month
    expr: "DATE_TRUNC('month', cal_dim.full_date)"
  - name: Purchase Year
    expr: YEAR(cal_dim.full_date)
  - name: Customer City
    expr: "COALESCE(cust_dim.customer_city, cust_dim.loc_dim.city, 'Unknown')"
  - name: Customer State
    expr: "COALESCE(cust_dim.loc_dim.state, 'Unknown')"
  - name: All Payment Value
    expr: SUM(payment_value) OVER ()             # fixed global denominator

measures:
  - name: Total Payment Value
    expr: SUM(payment_value)
  - name: Total Payment Records
    expr: COUNT(*)
  - name: Distinct Orders with Payments
    expr: COUNT(DISTINCT order_id)
  - name: Average Payment Value
    expr: MEASURE(`Total Payment Value`) / MEASURE(`Total Payment Records`)
  - name: Average Installments
    expr: AVG(payment_installments)
  - name: Payment Value Contribution
    expr: MEASURE(`Total Payment Value`) / ANY_VALUE(`All Payment Value`)
    format: { type: percentage, decimal_places: { type: exact, places: 2 } }
```

</details>

---

## 5.9 mv_review_analytics — what it does

Customer satisfaction over `fact_reviews` (review grain — reviews and orders are **not** 1:1: 769 orders have no review). Sentiment buckets: Positive = scores 4–5, Negative = 1–2, neutral = 3. The 91 reviews without creation timestamps keep NULL dates and are counted only in a dedicated missing-timestamp measure — never silently dropped.

| Dimensions (7) | Measures (9) |
| --- | --- |
| Review Score · Review Creation Date/Month/Year · Customer City · Customer State · Order Purchase Date | Total Reviews 99,223 · Average Review Score 4.09 · Five-Star Reviews 57,327 · One-Star Reviews 11,424 · Positive Reviews 76,469 · Negative Reviews 14,575 · Positive Review Percentage 77.07% · Negative Review Percentage 14.69% · Reviews with Missing Timestamps 91 |

<details>
<summary><b>Full metric view code (click to expand)</b></summary>

```yaml
version: 1.1
source: ecommerce_analytics.gold.fact_reviews
joins:
  - name: cust_dim
    source: ecommerce_analytics.gold.dim_customer
    "on": source.customer_key = cust_dim.customer_key
    joins:
      - name: loc_dim
        source: ecommerce_analytics.gold.dim_location
        "on": cust_dim.location_key = loc_dim.location_key
        rely: { at_most_one_match: true }
    rely: { at_most_one_match: true }
  - name: cal_dim
    source: ecommerce_analytics.gold.dim_calendar
    "on": source.purchase_date_key = cal_dim.date_key
    rely: { at_most_one_match: true }

dimensions:
  - name: Review Score
    expr: review_score
  - name: Review Creation Date
    expr: "DATE_TRUNC('day', review_creation_date)"   # NULL for 91 records
  - name: Review Creation Month
    expr: "DATE_TRUNC('month', review_creation_date)"
  - name: Review Creation Year
    expr: YEAR(review_creation_date)
  - name: Customer City
    expr: "COALESCE(cust_dim.customer_city, cust_dim.loc_dim.city, 'Unknown')"
  - name: Customer State
    expr: "COALESCE(cust_dim.loc_dim.state, 'Unknown')"
  - name: Order Purchase Date
    expr: "DATE_TRUNC('day', cal_dim.full_date)"

measures:
  - name: Total Reviews
    expr: COUNT(*)
  - name: Average Review Score
    expr: AVG(review_score)
  - name: Five-Star Reviews
    expr: COUNT(*) FILTER (WHERE review_score = 5)
  - name: One-Star Reviews
    expr: COUNT(*) FILTER (WHERE review_score = 1)
  - name: Positive Reviews
    expr: "COUNT(*) FILTER (WHERE review_score IN (4, 5))"
  - name: Negative Reviews
    expr: "COUNT(*) FILTER (WHERE review_score IN (1, 2))"
  - name: Positive Review Percentage
    expr: "SUM(CASE WHEN review_score IN (4, 5) THEN 1 ELSE 0 END) / NULLIF(COUNT(review_score), 0)"
    format: { type: percentage, decimal_places: { type: exact, places: 2 } }
  - name: Negative Review Percentage
    expr: "SUM(CASE WHEN review_score IN (1, 2) THEN 1 ELSE 0 END) / NULLIF(COUNT(review_score), 0)"
    format: { type: percentage, decimal_places: { type: exact, places: 2 } }
  - name: Reviews with Missing Timestamps
    expr: COUNT(*) FILTER (WHERE review_creation_date IS NULL)
```

</details>

---

## 5.10 Cross-view rules (why the numbers always agree)

* The 6 views are **never joined to each other** — the dashboard binds one dataset to exactly one view.
* Anchors are consistent by construction: sales = product (112,650 items / 13.59M revenue); sales = customer (98,666 orders); customer revenue = merch + freight (15,843,553.24).
* Review view has **no Purchase Year dimension** — so the dashboard's Purchase Year global filter intentionally does not bind it (documented incompatibility).
* Known cosmetic inconsistency (safe to fix): `mv_sales_analytics` says Order Date/Month/Year while the others say Purchase Date/Month/Year — values are identical.

Next: how the dashboard consumes these views — [06-README-Dashboard.md](#file-1426345317376388).
