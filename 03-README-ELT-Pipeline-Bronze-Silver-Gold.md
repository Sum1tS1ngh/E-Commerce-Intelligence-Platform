# 3 · ELT Pipeline — Bronze → Silver → Gold (`olist_tranformation`)

This section documents the Spark Declarative Pipeline that does all the transformation work: it reads the 9 raw Bronze tables and builds the clean Silver layer, then builds the Gold star schema.

---

## 3.1 Pipeline overview

| Property | Value |
| --- | --- |
| Pipeline name | `olist_tranformation` |
| Pipeline id | `3ee922ef-d0d4-4f8f-afd9-937979074190` |
| Type | Spark Declarative Pipeline (SDP, formerly DLT) — Python source files, `@dp.materialized_view` datasets |
| Catalog / default target schema | `ecommerce_analytics` / `silver` (⚠ must stay `silver`, see gotcha below) |
| Compute | Serverless, Photon enabled, **triggered mode** (runs only when started — no continuous mode) |
| Source file 1 | `Bronze-to-Silver/my_transformation.py` (id 783160742114352) — 10 Silver datasets |
| Source file 2 | `silver-to-gold/gold transformation.py` (id 1511664460724436) — 10 Gold datasets |
| Source files location | `/Workspace/Users/smitsingh019@gmail.com/New Pipeline 2026-12-13 18:08/` |

> The pipeline definition file `olist_tranformation.dbpipeline.json` lives in this folder, but its **libraries** point at the two source `.py` files above (they contain the actual transformation code).

---

## 3.2 Pipeline diagram (what runs, in order)

```text
                    BRONZE (9 raw tables)
  ┌────────────────────────────────────────────────────────────┐
  │ neon_orders   neon_order_items   neon_products   neon_sellers │
  │ contact      bronze_geolocation bronze_order_payments          │
  │ bronze_order_reviews    bronze_category_translation           │
  └───────┬───────────────────────────────────────────────────────┘
          │  FILE 1: my_transformation.py   (Bronze → Silver)
          │  · cast all-STRING CSV columns to proper types
          │  · parse timestamps safely (try_to_timestamp)
          │  · exact-duplicate removal (geolocation: 261,831 dups)
          │  · keep PRIMARY Salesforce contact, quarantine duplicate
          │  · corrupted review rows → quarantine (26 CRITICAL)
          │  · data-quality expectations (warn level) on every table
          │  · quarantine_records audit table (50,894 entries)
          ▼
                    SILVER (10 tables: 9 business + quarantine_records)
  ┌────────────────────────────────────────────────────────────┐
  │ customers 99,441 · orders 99,441 · order_items 112,650       │
  │ products 32,951 · sellers 3,095 · geolocation 738,332        │
  │ order_payments 103,886 · order_reviews 99,223               │
  │ category_translation 71 · quarantine_records 50,894          │
  └───────┬───────────────────────────────────────────────────────┘
          │  FILE 2: gold transformation.py   (Silver → Gold)
          │  · build star schema: surrogate keys via xxhash64
          │  · dim_location: modal city/state per zip prefix + mean lat/lng
          │  · dim_calendar: generated 2016-01-01 → 2018-12-31
          │  · facts keep measures (delivery days, delay, item totals)
          │  · gold_validation_results: 28 automated checks (all PASS)
          ▼
                    GOLD (10 tables — star schema)
  ┌────────────────────────────────────────────────────────────┐
  │ dim_customer · dim_product · dim_seller · dim_location ·    │
  │ dim_calendar  +  fact_sales · fact_orders · fact_payments · │
  │ fact_reviews  +  gold_validation_results                    │
  └────────────────────────────────────────────────────────────┘
```

---

## 3.3 Stage 1 — Bronze → Silver: what it does

`my_transformation.py` (a 1:1 port of the reference notebook `silver_layer_transformation`, Sections 1–18) defines **10 `@dp.materialized_view` datasets**:

1. **Type casting** — every all-STRING CSV column is cast to its real type (numbers, dates, timestamps). Timestamps are parsed with `try_to_timestamp` (never plain `to_timestamp`, which throws on bad text under the CORRECTED policy).
2. **Deduplication** — exact duplicates are removed where the source genuinely has them: geolocation has 261,831 exact duplicate rows removed (1,000,163 → 738,332).
3. **Salesforce contact merge** — every Olist customer has exactly 2 identical Salesforce contacts; Silver keeps the primary (lowest `sf_contact_id`) and quarantines 49,999 duplicates (INFO). Unreliable Salesforce mailing state/country fields are kept RAW, never promoted.
4. **Customers dimension source** — Olist has no customer CSV, so `customers` is built from distinct `neon_orders.customer_id`; `customer_unique_id` is reserved and stays NULL.
5. **Corruption handling** — 26 corrupted review rows are quarantined (CRITICAL): 99,249 raw review rows → 99,223 clean ones.
6. **Data quality** — every dataset carries **warn-level expectations** (PK uniqueness, FK integrity, valid weights, parseable timestamps). Violations never stop the run; they land in `quarantine_records` instead (lazy framework — no extra `.count()` actions).

| Silver table | Rows | Notes |
| --- | --- | --- |
| `customers` | 99,441 | built from `neon_orders.customer_id` |
| `orders` | 99,441 | typed, validated |
| `order_items` | 112,650 | order-item grain |
| `products` | 32,951 | joined with category translation |
| `sellers` | 3,095 | |
| `geolocation` | 738,332 | after exact-dedup |
| `order_payments` | 103,886 | |
| `order_reviews` | 99,223 | 26 corrupted quarantined |
| `category_translation` | 71 | Portuguese → English categories |
| `quarantine_records` | 50,894 | CRITICAL 26 · WARNING 97 · INFO 50,771 |

**Verified quality:** 0 primary-key violations on all 8 business tables, 0 FK orphans on all 6 relationships.

---

## 3.4 Stage 2 — Silver → Gold: what it does

`gold transformation.py` builds the **star schema** (10 materialized views) — full table-by-table detail in [04-README-Gold-Layer.md](#file-1426345317376386). In short:

* **Surrogate keys**: `xxhash64(business key)` wrapped in `when(isNotNull(...))` so a NULL business key stays NULL — every dim and fact is keyed by integer-style hashes instead of long strings.
* **dim_location** — 19,015 rows: one row per zip-code prefix, with the **modal city/state** for that prefix and mean lat/lng; `is_multi_city` flags the 8,555 prefixes that cover multiple cities.
* **dim_calendar** — 1,096 rows (2016-01-01 → 2018-12-31), generated with `spark.range` + `date_add` (SDP supports generated MVs with no table source).
* **Facts** keep derived measures: `item_total = price + freight`, actual/estimated delivery days, delivery delay, on-time flags.
* **Data quirks are preserved, never invented**: 8 delivered-status orders without delivery timestamps, 160 orders without approval timestamps, 91 reviews without creation timestamps stay NULL.
* **gold_validation_results** — 28 automated checks (row reconciliation, PK uniqueness, FK integrity, KPI cross-checks): all 28 PASS on every update.

---

## 3.5 Worked example — the journey of one order

```text
1. A customer places order #e481f... in 2017 → row lands in Neon PostgreSQL `retail.orders`
2. Pipeline `neon_postgres_to_bronze` copies it into bronze.neon_orders (typed)
3. my_transformation.py:
   · silver.orders        ← the order row, typed + validated
   · silver.order_items   ← its 3 line items (price, freight per item)
   · silver.order_payments← its credit-card payment (installments = 6)
   · silver.customers     ← the customer reference created from the order
4. gold transformation.py:
   · fact_orders   ← the order + actual_delivery_days = 11, delivery_delay_days = −14
   · fact_sales    ← 3 rows (order-item grain), customer_key/product_key/seller_key
   · fact_payments ← 1 row (order_id, payment_sequential)
   · keys: customer_key = xxhash64(customer_id), joined to dim_customer → dim_location
5. mv_order_analytics reports it: Total Orders +1, Delivered Orders +1, on-time (delay ≤ 0)
6. Dashboard "Order & Fulfilment" page shows the updated KPIs after the job's refresh step
```

---

## 3.6 How to run the pipeline

* **As part of the master job** — task `silver_and_gold_pip` of `Complete Job Architecture` (this is the normal path).
* **Manually** — Pipelines UI → `olist_tranformation` → **Start** → Update (full refresh recomputes everything; a normal update is incremental).
* A **dry run** validates the whole graph (syntax, expectations, table creation) without writing data.

---

## 3.7 Known gotchas (learned the hard way — respect these)

* ⚠ **Never change the pipeline's default target schema away from `silver`**. `my_transformation.py` publishes its 10 datasets with BARE names, so they go to the pipeline's default schema. When it was briefly set to `gold`, all 10 silver tables were duplicated into the Gold schema (fixed and dropped). `gold transformation.py` is immune — it always uses explicit `ecommerce_analytics.gold...` names.
* The pipeline libraries use the **exact file** `Bronze-to-Silver/my_transformation.py` (not a `**` glob), so the legacy reference notebook `silver_layer_transformation` is never accidentally parsed (its module-level `CREATE SCHEMA` fails pipeline parsing).
* The reference notebook is kept only for exploration — **the pipeline is the source of truth** for Silver.
