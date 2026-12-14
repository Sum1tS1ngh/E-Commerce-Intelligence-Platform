# 6 · Dashboard — "E-Commerce dashboard" and how it works

The AI/BI (Lakeview) dashboard is the consumption layer of the whole platform: every widget on every page queries one of the 6 semantic metric views — there is **no hand-written SQL for business metrics** anywhere in the dashboard.

| Property | Value |
| --- | --- |
| Dashboard name | `E-Commerce dashboard` ("Olist E-Commerce Performance & Customer Behaviour Analytics") |
| Dashboard id | `01f1f70bde011e1f8e89ee151ce502a3` |
| File | `E-Commerce Intelligence Platform/E-Commerce dashboard.lvdash.json` |
| Pages | 6 (+ a Global Filters page holding the filter widgets) |
| Widgets | ~80 (counters, bar/line/pie charts, tables, notes) |
| Datasets | 13 (6 UC metric views + 7 local Top-K views) |
| Filters | 4 global multi-select + 1 page-level (Payment Type, Payment page only) |

---

## 6.1 The 6 pages and what each shows

| Page | What it answers | Main widgets |
| --- | --- | --- |
| 1 · Executive Overview | "How is the business doing overall?" | KPI counters (revenue 13.59M BRL, AOV 160.58, 112,650 units, 98,666 orders, avg score 4.09), monthly revenue trend, top categories bar, order status pie |
| 2 · Customer Analytics | "Who and where are my customers?" | Customers by state/city, customer spend distribution, top customers table |
| 3 · Product Analytics | "What sells?" | Top products & categories (revenue + share), revenue contribution, category comparison |
| 4 · Order & Fulfilment | "Do we deliver well?" | Delivery KPIs (avg 12.50 days, on-time 93.23%, missing timestamps 2,965), status mix, delivery-time comparison |
| 5 · Payment Analytics | "How do customers pay?" | Payment type mix (credit card 76,795 · boleto · voucher · debit), installments, payment value 16.01M, page-level Payment Type filter |
| 6 · Reviews & Satisfaction | "Are customers happy?" | Score distribution (avg 4.09), sentiment split (Positive 77.07% / Negative 14.69% / Neutral), monthly sentiment trend |

---

## 6.2 The 13 datasets — how the dashboard is wired to the semantic layer

| Dataset | Built from | Used for |
| --- | --- | --- |
| `sales_analytics` | `mv_sales_analytics` (direct) | Executive + cross-page revenue widgets |
| `customer_analytics_mv` | `mv_customer_analytics` (direct) | Customer page |
| `product_analytics_mv` | `mv_product_analytics` (direct) | Product page |
| `order_analytics_mv` | `mv_order_analytics` (direct) | Order & Fulfilment page |
| `payment_analytics_mv` | `mv_payment_analytics` (direct) | Payment page |
| `review_analytics_mv` | `mv_review_analytics` (direct) | Reviews page |
| `top_products`, `top_categories`, `top_products_by_category`, `top_customers`, `customer_spend_distribution`, `delivery_time_comparison`, `review_sentiment` (7) | **local metric views** layered on ONE UC view each, using `ROW_NUMBER()` + `MEASURE()` for Top-K and pre-bucketed distributions | pre-ranked Top-10 charts and spend buckets; not bound to filters (no filter columns) |

**Rule enforced everywhere:** the six UC metric views are never joined to each other — each dataset originates from exactly one view, which is why revenue can never be multiplied by fan-out joins.

---

## 6.3 How the filters work

```text
Global filters (multi-select, cross every page where the column exists):
  Purchase Year      → binds sales · customer · product · order · payment (NOT review — view has no year dim)
  Customer State     → binds all except product
  Product Category   → binds sales + product only
  Order Status       → binds sales + customer + order
Page filter (Payment page only): Payment Type → payment widgets
```

Two behaviors worth knowing:

* **Fixed-LOD shares stay global:** the Revenue Contribution chart (fixed denominator inside `mv_product_analytics`) keeps global shares even when filters are applied — verified empirically (health_beauty 9.26%, watches_gifts 8.87% unchanged under a 2-category filter).
* **Review monthly trend** uses a `Review Creation Month IS NOT NULL` widget filter because 91 reviews lack timestamps.

---

## 6.4 How the dashboard works, step by step

```text
1. A widget is rendered → its dataset query runs against its metric view on the SQL warehouse
2. The metric view aggregates the Gold fact at the widget's grouping (dims) with the view's measures
3. Global/page filters push down into the query as WHERE predicates on the view's dimensions
4. Local Top-K datasets are pre-ranked (ROW_NUMBER over MEASURE) so the widget shows only the Top 10
5. The job's Dashboard_refresh task emails the dashboard snapshot to subscribers after every run
```

## 6.5 Design notes

* Enterprise theme: white/light canvas, Inter font, accent blue #2E6DB4, series palette blue/light-blue/green/slate/red; green = delivered/Positive, red = canceled/Negative (never adjacent).
* KPI definitions live in per-page note widgets and in counter tooltips; counters are compact (subtitle hidden to avoid clipping).
* Single-series bars are monochrome accent-blue — color only encodes a second dimension where it adds meaning.

Next: how everything is orchestrated — [07-README-Complete-Job-Architecture.md](#file-1426345317376389).
