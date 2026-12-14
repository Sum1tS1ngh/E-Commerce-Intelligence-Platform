# E-Commerce Intelligence Platform — Complete Documentation

An end-to-end Lakehouse platform built on the **Olist Brazilian e-commerce dataset** plus live **PostgreSQL (Neon)** and **Salesforce** sources. It follows the **Medallion Architecture** (Bronze → Silver → Gold), adds a **semantic layer of 6 Unity Catalog metric views**, and finishes with an **AI/BI dashboard** — all orchestrated by a single **Complete Job Architecture** job.

**Workspace location:** `/Workspace/Users/smitsingh019@gmail.com/E-Commerce Intelligence Platform/`

---

## 1. Complete Architecture Diagram (end to end)

```text
 EXTERNAL SOURCES                INGESTION                        LAKEHOUSE (Unity Catalog)                CONSUMPTION
 ════════════════                ══════════                        ════════════════════════════                ═══════════

 ┌─────────────────┐    ┌─────────────────────────────┐
 │ Neon PostgreSQL │    │ Managed Ingestion Pipeline   │    ┌─────────────── BRONZE (raw) ────────────────┐
 │ neondb.retail   ├───▶│ neon_postgres_to_bronze      ├───▶│ ecommerce_analytics.bronze                  │
 │  orders         │    │ (Lakeflow Connect,           │    │  neon_orders, neon_order_items,             │
 │  order_items    │    │  connection:                 │    │  neon_products, neon_sellers                │
 │  products       │    │  neon_postgresql_connection)│    └──────────────────┬─────────────────────────┘
 │  sellers        │    └─────────────────────────────┘                       │
 │                 │                                                          ▼
 │ ┌─────────────┐ │    ┌─────────────────────────────┐    ┌─────────────── BRONZE (raw) ────────────────┐
 │ │  Salesforce │ ├───▶│ Managed Ingestion Pipeline   ├───▶│ ecommerce_analytics.bronze.contact           │
 │ │  Contact    │ │    │ "Salesforce"                 │    └──────────────────┬─────────────────────────┘
 │ └─────────────┘ │    │ (connection:                 │                       │
 └─────────────────┘    │  salesforce_t_bronze)        │                       │
                        └─────────────────────────────┘                       │
 ┌─────────────────┐                                                          │
 │ UC Volume       │    Notebook: source3_bronze_ingestion                     │
 │ blob_cloud      ├───▶(reads CSVs, keeps raw strings,      ─────────────────▶ BRONZE
 │  4 Olist CSVs   │     adds audit columns, error-if-exists)  bronze_geolocation, bronze_order_payments,
 └─────────────────┘                                         bronze_order_reviews, bronze_category_translation
                                                                    │
                                                                    ▼  Spark Declarative Pipeline
                                                        ┌───────────────────────────────────────────┐
                                                        │ olist_tranformation                       │
                                                        │  file 1: Bronze-to-Silver/                 │
                                                        │          my_transformation.py              │
                                                        │  file 2: silver-to-gold/                   │
                                                        │          gold transformation.py            │
                                                        └───────────┬───────────────┬───────────────┘
                                                                    │               │
                                              ┌───────────────────────▼──┐  ┌───────────▼───────────────┐
                                              │ SILVER (cleaned, typed)   │  │ GOLD (star schema)        │
                                              │ ecommerce_analytics.silver│  │ ecommerce_analytics.gold │
                                              │ 9 business tables +      │─▶│ 5 dims + 4 facts +       │
                                              │ quarantine_records        │  │ gold_validation_results   │
                                              └───────────────────────────┘  └───────────┬───────────────┘
                                                                                           │
                                                                                           ▼
                                                                        ┌────────────────────────────────────┐
                                                                        │ SEMANTIC LAYER                     │
                                                                        │ ecommerce_analytics.semantic       │
                                                                        │ 6 metric views:                    │
                                                                        │  mv_sales, mv_customer, mv_product,│
                                                                        │  mv_order, mv_payment, mv_review    │
                                                                        └───────────────┬────────────────────┘
                                                                                        ▼
                                                                        ┌────────────────────────────────────┐
                                                                        │ AI/BI DASHBOARD                    │
                                                                        │ "E-Commerce dashboard"             │
                                                                        │ 6 pages · ~80 widgets · 4 global  │
                                                                        │ filters                            │
                                                                        └────────────────────────────────────┘
```

---

## 2. Section READMEs (each part documented in its own file)

| # | File | What it covers |
| --- | --- | --- |
| 1 | [01-README-Ingestion-Pipelines.md](#file-1426345317376383) | The 2 managed ingestion pipelines (PostgreSQL + Salesforce): names, connections, source-to-target mapping, how they run |
| 2 | [02-README-Blob-Cloud-to-Bronze.md](#file-1426345317376384) | The `blob_cloud` UC Volume and the `source3_bronze_ingestion` notebook code that lands 4 Olist CSVs into Bronze |
| 3 | [03-README-ELT-Pipeline-Bronze-Silver-Gold.md](#file-1426345317376385) | The `olist_tranformation` Spark Declarative Pipeline: the two source files, what each stage does, pipeline diagram, example |
| 4 | [04-README-Gold-Layer.md](#file-1426345317376386) | All 10 Gold tables — why 10, what each one holds, star-schema diagram, example star-join query |
| 5 | [05-README-Semantic-Layer-Metric-Views.md](#file-1426345317376387) | The semantic schema and all 6 metric views — dims/measures of each, the full code of each, and how to view them yourself |
| 6 | [06-README-Dashboard.md](#file-1426345317376388) | The "E-Commerce dashboard": pages, datasets, filters, and how it works |
| 7 | [07-README-Complete-Job-Architecture.md](#file-1426345317376389) | The "Complete Job Architecture" job: task graph, how everything runs, and the different ways to schedule it |

---

## 3. Asset inventory (all real workspace objects)

### Pipelines

| Name | Type | What it does |
| --- | --- | --- |
| `neon_postgres_to_bronze` | Managed ingestion (Lakeflow Connect) | Streams 4 tables from Neon PostgreSQL `neondb.retail` into Bronze as streaming tables |
| `Salesforce` | Managed ingestion (Lakeflow Connect) | Ingests Salesforce `Contact` objects into `bronze.contact` |
| `olist_tranformation` | Spark Declarative Pipeline (SDP) | ELT: Bronze → Silver (clean/validate/quarantine) and Silver → Gold (star schema) |

### Notebooks, files, dashboards

| Name | What it does |
| --- | --- |
| `source3_bronze_ingestion` (notebook) | Lands the 4 Olist CSV files from the `blob_cloud` volume into Bronze, raw and untouched |
| `my_transformation.py` | SDP source file: 10 Silver materialized views + expectations + quarantine framework |
| `gold transformation.py` | SDP source file: 10 Gold star-schema materialized views + 28 validation checks |
| `silver_layer_transformation` (notebook) | Legacy reference copy of the Silver logic — kept for exploration only, NOT the source of truth |
| `E-Commerce dashboard` | AI/BI dashboard over the 6 metric views |

### Jobs

| Name | What it runs |
| --- | --- |
| `Complete Job Architecture` | The full end-to-end run: 3 ingestions in parallel → SDP pipeline → dashboard refresh |
| `neon_postgres_to_bronze job` | Runs only the PostgreSQL ingestion pipeline |
| `Salesforce job` | Runs only the Salesforce ingestion pipeline |

---

## 4. The data at a glance (verified numbers)

| Layer | Object | Rows / value |
| --- | --- | --- |
| Bronze | `neon_orders` | 99,441 |
| Bronze | `neon_order_items` | 112,650 |
| Bronze | `neon_products` | 32,951 |
| Bronze | `neon_sellers` | 3,095 |
| Bronze | `contact` (Salesforce) | 99,998 |
| Bronze | `bronze_geolocation` | 1,000,163 |
| Bronze | `bronze_order_payments` | 103,886 |
| Bronze | `bronze_order_reviews` | 99,249 (26 corrupted rows quarantined in Silver) |
| Bronze | `bronze_category_translation` | 71 |
| Silver | 9 business tables + `quarantine_records` | 50,894 quarantine entries |
| Gold | `fact_sales` | 112,650 items · revenue 13,591,643.70 BRL |
| Gold | `fact_orders` | 99,441 orders · 96,470 confirmed deliveries |
| Gold | `fact_payments` | 103,886 records · 16,008,872.12 BRL total |
| Gold | `fact_reviews` | 99,223 reviews · avg score 4.09 |
| Semantic | 6 metric views | 57 dimensions, 43 measures in total |
| Dashboard | 6 pages, ~80 widgets | 4 global filters + 1 page filter |

---

## 5. How to run everything

Run the job **Complete Job Architecture** (job id 190657384361773). It:

1. Runs `source3_bronze_ingestion` (volume → Bronze) — in parallel with
2. `neon_postgres_to_bronze` and `Salesforce` ingestion pipelines
3. Then runs `olist_tranformation` (Bronze → Silver → Gold)
4. Finally triggers the `E-Commerce dashboard` refresh subscription

Full details, the task graph, and all the scheduling options (cron, file arrival, per-source jobs, API) are in [07-README-Complete-Job-Architecture.md](#file-1426345317376389).
