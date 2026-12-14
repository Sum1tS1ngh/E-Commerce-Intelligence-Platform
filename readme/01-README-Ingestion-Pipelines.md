# 1 · Ingestion Pipelines — PostgreSQL (Neon) & Salesforce

This section documents the **two managed ingestion pipelines (Lakeflow Connect)** that pull data from external SaaS / database systems straight into the **Bronze** layer of `ecommerce_analytics`.

Both pipelines are **MANAGED_INGESTION** type: Databricks owns the ingestion code, you only configure the connection + tables. Each run reads changes from the source and lands them as Delta **streaming tables** in Bronze.

---

## 1.1 Pipeline A — `neon_postgres_to_bronze`

| Property | Value |
| --- | --- |
| Pipeline name | `neon_postgres_to_bronze` |
| Pipeline id | `e62f2dd4-2f71-4674-a2cb-be7842258754` |
| Type | Managed ingestion (POSTGRESQL) |
| Connection | `neon_postgresql_connection` (Unity Catalog connection to Neon) |
| Source catalog / schema | `neondb.retail` |
| Destination | `ecommerce_analytics.bronze` |

### What it does

It continuously (on each update) copies 4 PostgreSQL tables into Bronze, using the declared **primary keys** to track changes incrementally. Every column keeps its PostgreSQL type — this is the only typed path into Bronze (the CSV path is all-STRING).

| Source table (neondb.retail) | Bronze destination table | Primary key (used for incremental sync) | Rows landed |
| --- | --- | --- | --- |
| `orders` | `ecommerce_analytics.bronze.neon_orders` | `order_id` | 99,441 |
| `order_items` | `ecommerce_analytics.bronze.neon_order_items` | `order_id`, `order_item_id` | 112,650 |
| `products` | `ecommerce_analytics.bronze.neon_products` | `product_id` | 32,951 |
| `sellers` | `ecommerce_analytics.bronze.neon_sellers` | `seller_id` | 3,095 |

### Diagram

```text
Neon PostgreSQL (neondb.retail)
 ├─ orders       ─┐                     ecommerce_analytics.bronze
 ├─ order_items  ─┼──▶ pipeline ─────▶ ├─ neon_orders        (99,441)
 ├─ products     ─┤   neon_postgres_    ├─ neon_order_items  (112,650)
 └─ sellers     ─┘   to_bronze        ├─ neon_products     (32,951)
                     (PK-based
                      incremental)    └─ neon_sellers       (3,095)
```

---

## 1.2 Pipeline B — `Salesforce`

| Property | Value |
| --- | --- |
| Pipeline name | `Salesforce` |
| Pipeline id | `bc06076f-6f6f-4fe4-aad6-cd5485934472` |
| Type | Managed ingestion (SALESFORCE) |
| Connection | `salesforce_t_bronze` (Unity Catalog connection to Salesforce) |
| Source object | `Contact` (Salesforce standard object) |
| Destination | `ecommerce_analytics.bronze.contact` |

### What it does

Ingests Salesforce `Contact` records into the Bronze `contact` table (99,998 rows). Each run synchronizes the changes from Salesforce using the connector's own change tracking.

### Diagram

```text
Salesforce
 └─ Contact (objects) ──▶ pipeline "Salesforce" ──▶ ecommerce_analytics.bronze.contact
                         (connection:                (99,998 rows)
                          salesforce_t_bronze)
```

### How Salesforce data is used downstream

Each Olist customer appears **twice** in Salesforce as an identical contact — `Contact.LastName` equals the Olist `customer_id` for 100% of the 99,998 contacts. The Silver layer keeps the primary contact (lowest `sf_contact_id`) and quarantines the 49,999 duplicates as INFO-level records. The Salesforce mailing state / country fields are unreliable (they contain Indian states / "India") and are kept RAW in Silver, never promoted to Gold.

---

## 1.3 How to run these pipelines

There are three ways (all currently in use in this workspace):

1. **Inside the master job** — the `Complete Job Architecture` job runs both pipelines as tasks `ingest_postgresql` and `ingest_salesforce` (in parallel with the volume ingestion). See [07-README-Complete-Job-Architecture.md](#file-1426345317376389).
2. **Standalone jobs** — two dedicated jobs exist for running a single source on its own:
   * `neon_postgres_to_bronze job` (job id 1099067024772646) → task `neon_postgres_to_bronze_job`
   * `Salesforce job` (job id 483978920894819) → task `Salesforce_job`
3. **Manually from the Pipelines UI** — open the pipeline and click **Start** (Full refresh or Update).

> **Note:** these managed pipelines are scheduled via their own job wrappers — when the master job runs them as pipeline tasks, it triggers a one-time update of each pipeline and waits for completion.
