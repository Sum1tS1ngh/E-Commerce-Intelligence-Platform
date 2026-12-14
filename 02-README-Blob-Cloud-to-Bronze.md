# 2 · Blob Cloud Volume → Bronze (Olist CSV ingestion notebook)

This section documents the **third ingestion source**: four original Olist CSV files uploaded into a Unity Catalog **Volume** (`blob_cloud`), and the notebook `source3_bronze_ingestion` that lands them into Bronze.

---

## 2.1 The Volume (where the raw files live)

| Property | Value |
| --- | --- |
| Volume path | `/Volumes/ecommerce_analytics/bronze/blob_cloud` |
| Notebook | `source3_bronze_ingestion` (id 2074316042709844) |
| Location | `E-Commerce Intelligence Platform/source3_bronze_ingestion` |

| File in the volume | → Bronze table created | Rows |
| --- | --- | --- |
| `olist_geolocation_dataset.csv` | `ecommerce_analytics.bronze.bronze_geolocation` | 1,000,163 |
| `olist_order_payments_dataset.csv` | `ecommerce_analytics.bronze.bronze_order_payments` | 103,886 |
| `olist_order_reviews_dataset.csv` | `ecommerce_analytics.bronze.bronze_order_reviews` | 99,249 |
| `product_category_name_translation.csv` | `ecommerce_analytics.bronze.bronze_category_translation` | 71 |

---

## 2.2 What the notebook does (Bronze = raw landing zone)

The Bronze layer's only job is to land data **exactly as it arrived**. For each CSV the notebook:

1. Reads the file with the **first row as header** and every column as `STRING` — no type casting, so original values are preserved exactly (casting happens later in Silver).
2. Adds four audit columns: `source_system`, `source_file`, `ingestion_timestamp`, `is_synthetic`.
3. Writes it to its own Delta table in `ecommerce_analytics.bronze`.

**Constraints respected:** no records are created, cleaned, deduplicated, or transformed (that is Silver's job). No existing tables are ever overwritten — the write uses **error-if-exists** mode and the loop skips any table that already exists. The 5 PostgreSQL/Salesforce Bronze tables are never touched.

---

## 2.3 The notebook code (full copy)

### Cell — the ingestion helper function

```python
from pyspark.sql import functions as F

# Root folder where the four Olist CSV files were uploaded
VOLUME_PATH = "/Volumes/ecommerce_analytics/bronze/blob_cloud"

def ingest_csv_to_bronze(source_file: str, table_name: str, source_system: str = "olist_csv") -> int:
    """
    Read one CSV file from the volume and write it to a NEW Bronze Delta table.

    - header=True       -> the first CSV row becomes the column names
    - inferSchema=False -> every column stays STRING (raw source values preserved)
    - multiLine=True    -> handles quoted text containing line breaks (e.g. review comments)
    - mode("error")     -> FAILS instead of overwriting if the table already exists
    """
    input_path = f"{VOLUME_PATH}/{source_file}"

    df_raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")
        .csv(input_path)
    )

    df_bronze = (
        df_raw
        .withColumn("source_system",        F.lit(source_system))   # where the data came from
        .withColumn("source_file",          F.lit(source_file))     # original file name
        .withColumn("ingestion_timestamp",  F.current_timestamp()) # when this load happened
        .withColumn("is_synthetic",         F.lit(False))           # real source data, not synthetic
    )

    (
        df_bronze.write
        .format("delta")
        .mode("error")                      # never overwrite an existing table
        .saveAsTable(table_name)
    )

    return df_bronze.count()
```

### Cell — run the four ingestions (idempotent: skips existing tables)

```python
# (source file inside the volume, fully qualified Bronze table name)
tables_to_ingest = [
    ("olist_geolocation_dataset.csv",         "ecommerce_analytics.bronze.bronze_geolocation"),
    ("olist_order_payments_dataset.csv",     "ecommerce_analytics.bronze.bronze_order_payments"),
    ("olist_order_reviews_dataset.csv",      "ecommerce_analytics.bronze.bronze_order_reviews"),
    ("product_category_name_translation.csv", "ecommerce_analytics.bronze.bronze_category_translation"),
]

for source_file, table_name in tables_to_ingest:
    if spark.catalog.tableExists(table_name):
        # Never overwrite: skip a table that was already ingested
        print(f"SKIPPED (table already exists): {table_name}")
        continue

    row_count = ingest_csv_to_bronze(source_file, table_name)
    print(f"CREATED {table_name}  <-  {source_file}  ({row_count} rows)")
```

### Cell — validation (schema + sample + row count)

```python
for _, table_name in tables_to_ingest:
    print("=" * 90)
    print(f"TABLE: {table_name}")
    print("=" * 90)

    df = spark.table(table_name)

    df.printSchema()          # 1. Schema — all STRING + 4 metadata columns
    df.show(5, truncate=False) # 2. First 5 rows, full text
    print(f"Row count: {df.count()}\n")  # 3. Row count
```

### Verified output of the run

```text
CREATED ecommerce_analytics.bronze.bronze_geolocation        <- olist_geolocation_dataset.csv          (1000163 rows)
CREATED ecommerce_analytics.bronze.bronze_order_payments    <- olist_order_payments_dataset.csv      (103886 rows)
CREATED ecommerce_analytics.bronze.bronze_order_reviews     <- olist_order_reviews_dataset.csv       (99249 rows)
CREATED ecommerce_analytics.bronze.bronze_category_translation <- product_category_name_translation.csv  (71 rows)
```

---

## 2.4 How the code works, in simple terms

* `spark.read...csv()` loads the file. `header=True` uses the first row as column names; because `inferSchema` is off, **every column arrives as STRING** — exactly the raw text from the file, no numeric or date conversion.
* `multiLine=True` handles quoted multi-line text (important for the review comments, which contain line breaks).
* `withColumn(...)` appends the four audit columns next to the raw data. `F.lit()` writes a fixed value into every row; `F.current_timestamp()` stamps each row with the load moment.
* `.format("delta").saveAsTable(...)` writes a Delta table into `ecommerce_analytics.bronze`.
* `.mode("error")` makes the write **fail rather than overwrite** if the table already exists — combined with the `tableExists` check this makes every run idempotent and non-destructive.

---

## 2.5 Bronze after all three sources

```text
ecommerce_analytics.bronze (9 tables)
 ├─ neon_orders, neon_order_items, neon_products, neon_sellers   ← PostgreSQL (pipeline, typed)
 ├─ contact                                                        ← Salesforce (pipeline)
 └─ bronze_geolocation, bronze_order_payments,
   bronze_order_reviews, bronze_category_translation              ← Olist CSVs (this notebook, all STRING)
```

Next: the ELT pipeline turns these 9 raw tables into clean Silver — see [03-README-ELT-Pipeline-Bronze-Silver-Gold.md](#file-1426345317376385).
