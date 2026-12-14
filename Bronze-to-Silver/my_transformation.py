"""
Bronze -> Silver transformations for the `olist_tranformation` pipeline.

Root cause of the previous NO_TABLES_IN_PIPELINE failure: this file was empty,
so the pipeline had no table definitions. It now defines the nine Silver
business tables as materialized views plus a `quarantine_records` audit table,
ported 1:1 from the verified `silver_layer_transformation` notebook (Bronze
profiled 2026-12-13).

Pipeline-specific adaptations (business logic unchanged):
  * Tables are declared with @dp.materialized_view - the pipeline owns writes.
  * CRITICAL exclusions and WARNING sanitizations use the same filters; soft
    checks also surface as warn-level expectations for monitoring.
  * No .count() actions inside dataset definitions: bulk INFO summaries are
    produced with lazy aggregations instead.
  * Review timestamps parse with try_to_timestamp: unparseable values become
    NULL (row kept) instead of raising CANNOT_PARSE_TIMESTAMP, which is what
    broke the notebook's quarantine write (Section 16).
"""

from functools import reduce
from typing import List, Tuple

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CATALOG = "ecommerce_analytics"
BRONZE = f"{CATALOG}.bronze"

# Categorical reference lists - verified against Bronze on 2026-12-13.
# Extend (never shrink) if a source legitimately introduces new values.
ORDER_STATUSES = ["delivered", "shipped", "canceled", "unavailable",
                  "invoiced", "processing", "created", "approved"]
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card", "not_defined"]

# Olist CSV timestamps are stored as strings in this exact format.
TS_FORMAT = "yyyy-MM-dd HH:mm:ss"

# SQL IN-lists for expectation constraints.
_STATUS_IN = "('" + "','".join(ORDER_STATUSES) + "')"
_PAYMENT_IN = "('" + "','".join(PAYMENT_TYPES) + "')"


# ---------------------------------------------------------------------------
# Shared cleaning / quarantine helpers (pure, lazy DataFrame functions)
# ---------------------------------------------------------------------------

def trim_and_nullify_strings(df: DataFrame) -> DataFrame:
    """Trim whitespace from every string column; empty/blank strings -> NULL."""
    exprs = []
    for c, dtype in df.dtypes:
        if dtype == "string":
            exprs.append(F.when(F.length(F.trim(F.col(c))) > 0, F.trim(F.col(c))).alias(c))
        else:
            exprs.append(F.col(c))
    return df.select(*exprs)


def standardize_provenance(df: DataFrame, source_system: str) -> DataFrame:
    """Ensure every Silver table carries the same provenance block:
    source_system, source_file, ingestion_timestamp, is_synthetic.
    Keeps Bronze provenance columns when the source already provides them
    (Olist CSV tables do; the Neon/Salesforce tables do not)."""
    out = df
    if "source_system" in out.columns:
        out = out.withColumn("source_system", F.coalesce(F.trim(F.col("source_system")), F.lit(source_system)))
    else:
        out = out.withColumn("source_system", F.lit(source_system))
    if "source_file" not in out.columns:
        out = out.withColumn("source_file", F.lit(None).cast("string"))
    else:
        out = out.withColumn("source_file", F.trim(F.col("source_file")))
    if "ingestion_timestamp" not in out.columns:
        out = out.withColumn("ingestion_timestamp", F.lit(None).cast("timestamp"))
    if "is_synthetic" not in out.columns:
        out = out.withColumn("is_synthetic", F.lit(False))
    else:
        out = out.withColumn("is_synthetic", F.coalesce(F.col("is_synthetic"), F.lit(False)))
    return out


def log_quarantine(df: DataFrame, source_table: str, source_system: str, error_type: str,
                    description: str, severity: str, record_id=None) -> DataFrame:
    """Build ONE quarantine frame from the failing rows (lazy).
    The complete original record is preserved as JSON in `original_record`."""
    ident = F.lit(None).cast("string") if record_id is None else record_id.cast("string")
    return df.select(
        F.lit(source_table).alias("source_table"),
        F.lit(source_system).alias("source_system"),
        ident.alias("record_identifier"),
        F.lit(severity).alias("severity"),
        F.lit(error_type).alias("error_type"),
        F.lit(description).alias("error_description"),
        F.current_timestamp().alias("quarantine_timestamp"),
        F.to_json(F.struct(*[F.col(c) for c in df.columns])).alias("original_record"),
    )


def _summary_frame(source_table: str, source_system: str, error_type: str, description: str,
                   severity: str, affected_count_df: DataFrame) -> DataFrame:
    """ONE summary row instead of one row per record - only when rows were
    affected. `affected_count_df` is a lazy one-row aggregate with an
    `affected_rows` column (no actions are evaluated inside dataset code)."""
    return (affected_count_df
            .filter("affected_rows > 0")
            .select(
                F.lit(source_table).alias("source_table"),
                F.lit(source_system).alias("source_system"),
                F.lit("SUMMARY").alias("record_identifier"),
                F.lit(severity).alias("severity"),
                F.lit(error_type).alias("error_type"),
                F.concat(F.lit(f"{description} (affected rows: "),
                         F.col("affected_rows").cast("string"), F.lit(")")).alias("error_description"),
                F.current_timestamp().alias("quarantine_timestamp"),
                F.lit(None).cast("string").alias("original_record"),
            ))


def _union_frames(frames: List[DataFrame]) -> DataFrame:
    return reduce(DataFrame.unionByName, frames)


def drop_null_critical(df: DataFrame, id_cols: List[str], source_table: str,
                       source_system: str, severity: str = "CRITICAL") -> Tuple[DataFrame, DataFrame]:
    """CRITICAL: rows with a NULL/blank critical identifier are excluded from
    Silver and quarantined with the full original record."""
    cond = F.lit(False)
    for c in id_cols:
        cond = cond | F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")
    q = log_quarantine(df.filter(cond), source_table, source_system, "null_critical_id",
                       f"Missing critical identifier in: {', '.join(id_cols)}; row excluded from Silver",
                       severity, record_id=F.concat_ws("|", *[F.col(c).cast("string") for c in id_cols]))
    return df.filter(~cond), q


def deduplicate(df: DataFrame, key_cols: List[str], source_table: str,
                source_system: str) -> Tuple[DataFrame, DataFrame]:
    """Two-stage deduplication (no .count() actions - lazy aggregates only):
    1. Exact full-row duplicates -> keep one copy, INFO summary entry.
    2. Same business key with conflicting values -> keep the deterministic
       first row, quarantine the rest as CRITICAL (originals preserved)."""
    dup_counts = (df.groupBy(*df.columns).agg(F.count(F.lit(1)).alias("__n"))
                    .filter("__n > 1"))
    exact_summary = _summary_frame(
        source_table, source_system, "exact_duplicate_removed",
        "Identical full-row duplicates removed; one copy kept (identical rows remain in Bronze)",
        "INFO", dup_counts.agg(F.sum(F.col("__n") - F.lit(1)).alias("affected_rows")))
    stage1 = df.dropDuplicates()
    w = Window.partitionBy(*key_cols).orderBy(*key_cols)
    ranked = stage1.withColumn("__rk", F.row_number().over(w))
    conflicts = ranked.filter(F.col("__rk") > 1).drop("__rk")
    conflict_q = log_quarantine(conflicts, source_table, source_system, "duplicate_key_conflict",
                                f"Conflicting duplicate primary key {key_cols}; first row kept deterministically, this record excluded",
                                "CRITICAL",
                                record_id=F.concat_ws("|", *[F.col(c).cast("string") for c in key_cols]))
    keep = ranked.filter(F.col("__rk") == 1).drop("__rk")
    return keep, _union_frames([exact_summary, conflict_q])


def fk_filter(df: DataFrame, fk_col: str, ref_df: DataFrame, ref_col: str, source_table: str,
             source_system: str, severity: str = "CRITICAL",
             record_id=None) -> Tuple[DataFrame, DataFrame]:
    """CRITICAL: rows whose foreign key has no match in the reference dataset
    are excluded from Silver and quarantined (referential integrity)."""
    ref = ref_df.select(F.col(ref_col).alias("__fk_ref"))
    orphans = df.join(F.broadcast(ref), df[fk_col] == F.col("__fk_ref"), "left_anti")
    q = log_quarantine(orphans, source_table, source_system, "foreign_key_violation",
                       f"{fk_col} has no match in reference {ref_col}; row excluded from Silver",
                       severity, record_id=record_id if record_id is not None else F.col(fk_col))
    kept = (df.join(F.broadcast(ref), df[fk_col] == F.col("__fk_ref"), "inner")
              .drop("__fk_ref"))
    return kept, q


def flag_invalid_string(df: DataFrame, col_name: str, pattern: str, source_table: str,
                        source_system: str, severity: str = "WARNING",
                        record_id=None) -> Tuple[DataFrame, DataFrame]:
    """WARNING: string columns failing a format pattern (NULLs included) are
    logged but KEPT in Silver as-is (soft checks like zip/state codes)."""
    bad = df.filter(F.col(col_name).isNull() | ~F.col(col_name).rlike(pattern))
    q = log_quarantine(bad, source_table, source_system, "invalid_format",
                       f"{col_name} does not match {pattern}; row kept as-is", severity, record_id=record_id)
    return df, q


def flag_categorical(df: DataFrame, col_name: str, allowed: List[str], source_table: str,
                     source_system: str, severity: str = "WARNING",
                     record_id=None) -> Tuple[DataFrame, DataFrame]:
    """WARNING: unexpected categorical values are KEPT in Silver but logged."""
    bad = df.filter(F.col(col_name).isNotNull() & ~F.col(col_name).isin(*allowed))
    q = log_quarantine(bad, source_table, source_system, "unexpected_categorical_value",
                       f"{col_name} not in allowed list {allowed}; row kept in Silver", severity,
                       record_id=record_id if record_id is not None else F.col(col_name))
    return df, q


def sanitize_numeric(df: DataFrame, col_name: str, valid_cond, source_table: str,
                     source_system: str, severity: str = "WARNING",
                     record_id=None) -> Tuple[DataFrame, DataFrame]:
    """WARNING: invalid numeric values are set to NULL (row KEPT) and logged."""
    bad = df.filter(F.col(col_name).isNotNull() & ~valid_cond)
    q = log_quarantine(bad, source_table, source_system, "invalid_numeric",
                       f"Invalid value in {col_name}; value replaced with NULL in Silver, row kept",
                       severity,
                       record_id=record_id if record_id is not None else F.col(col_name).cast("string"))
    out = df.withColumn(col_name,
                        F.when(F.col(col_name).isNull() | valid_cond, F.col(col_name)).otherwise(F.lit(None)))
    return out, q


def cast_string_to_numeric(df: DataFrame, col_name: str, target_type: str, pattern: str,
                           source_table: str, source_system: str, severity: str = "WARNING",
                           record_id=None) -> Tuple[DataFrame, DataFrame]:
    """Cast a string column to a numeric type. Unparseable values become NULL
    (row KEPT, logged). Used for the all-string Olist CSV tables."""
    bad = df.filter(F.col(col_name).isNotNull() & ~F.col(col_name).rlike(pattern))
    q = log_quarantine(bad, source_table, source_system, "unparseable_numeric",
                       f"{col_name} does not match {pattern}; cast to NULL, row kept", severity,
                       record_id=record_id if record_id is not None else F.col(col_name))
    out = df.withColumn(col_name,
                        F.when(F.col(col_name).isNull() | F.col(col_name).rlike(pattern),
                               F.col(col_name).cast(target_type)))
    return out, q


def parse_timestamp_col(df: DataFrame, col_name: str, source_table: str, source_system: str,
                        fmt: str = TS_FORMAT, severity: str = "WARNING",
                        record_id=None) -> Tuple[DataFrame, DataFrame]:
    """Parse a string timestamp column. try_to_timestamp returns NULL for
    unparseable values (row KEPT, logged) instead of raising
    CANNOT_PARSE_TIMESTAMP - the failure that broke the notebook's quarantine
    write on column-shifted review dates."""
    bad = df.filter(F.col(col_name).isNotNull()
                    & F.try_to_timestamp(F.col(col_name), F.lit(fmt)).isNull())
    q = log_quarantine(bad, source_table, source_system, "unparseable_timestamp",
                       f"{col_name} does not match format {fmt}; set to NULL, row kept", severity,
                       record_id=record_id)
    return df.withColumn(col_name, F.try_to_timestamp(F.col(col_name), F.lit(fmt))), q


# ---------------------------------------------------------------------------
# Table transforms - each returns (silver_df, quarantine_df)
# ---------------------------------------------------------------------------

def _orders_transform() -> Tuple[DataFrame, DataFrame]:
    """Preserve order_id/customer_id exactly; validate status and timestamps.
    Timestamps arrive already typed from PostgreSQL (verified)."""
    df = trim_and_nullify_strings(spark.read.table(f"{BRONZE}.neon_orders"))
    df, q1 = drop_null_critical(df, ["order_id", "customer_id"], "neon_orders", "postgres_neon")
    df, q2 = deduplicate(df, ["order_id"], "neon_orders", "postgres_neon")
    df, q3 = flag_categorical(df, "order_status", ORDER_STATUSES, "neon_orders", "postgres_neon",
                              severity="WARNING", record_id=F.col("order_id"))
    # INFO: NULL order_approved_at is legitimate for canceled/unavailable orders - row kept.
    q4 = log_quarantine(df.filter(F.col("order_approved_at").isNull()),
                        "neon_orders", "postgres_neon", "missing_timestamp",
                        "order_approved_at is NULL (typical for canceled/unavailable orders); row kept",
                        "INFO", record_id=F.col("order_id"))
    # WARNING: delivered before purchase would be a genuine defect - row kept, logged.
    q5 = log_quarantine(
        df.filter(F.col("order_delivered_customer_date") < F.col("order_purchase_timestamp")),
        "neon_orders", "postgres_neon", "delivered_before_purchase",
        "order_delivered_customer_date precedes order_purchase_timestamp; row kept", "WARNING",
        record_id=F.col("order_id"))
    silver = standardize_provenance(df, "postgres_neon").select(
        "order_id", "customer_id", "order_status",
        "order_purchase_timestamp", "order_approved_at",
        "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date",
        "source_system", "source_file", "ingestion_timestamp", "is_synthetic",
    )
    return silver, _union_frames([q1, q2, q3, q4, q5])


def _products_transform() -> Tuple[DataFrame, DataFrame]:
    """Preserve product_id, clean category names, fix the source's column-name
    typos, and sanitize invalid (non-positive) dimensions/weight (row kept)."""
    df = trim_and_nullify_strings(spark.read.table(f"{BRONZE}.neon_products"))
    df, q1 = drop_null_critical(df, ["product_id"], "neon_products", "postgres_neon")
    df, q2 = deduplicate(df, ["product_id"], "neon_products", "postgres_neon")
    # Source typo fix (documented rename - no data change):
    df = (df.withColumnRenamed("product_name_lenght", "product_name_length")
            .withColumnRenamed("product_description_lenght", "product_description_length"))
    qs = [q1, q2]
    # WARNING + sanitize: non-positive weight/dimensions become NULL (row kept; 4 verified rows).
    for c in ["product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]:
        df, qc = sanitize_numeric(df, c, F.col(c) > 0, "neon_products", "postgres_neon",
                                  record_id=F.col("product_id"))
        qs.append(qc)
    # INFO: NULL category is legitimate missing metadata (610 verified rows) - kept as NULL.
    qs.append(log_quarantine(df.filter(F.col("product_category_name").isNull()),
                             "neon_products", "postgres_neon", "missing_category",
                             "product_category_name is NULL; row kept with NULL category", "INFO",
                             record_id=F.col("product_id")))
    silver = standardize_provenance(df, "postgres_neon").select(
        "product_id", "product_category_name", "product_name_length", "product_description_length",
        "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm",
        "source_system", "source_file", "ingestion_timestamp", "is_synthetic",
    )
    return silver, _union_frames(qs)


def _sellers_transform() -> Tuple[DataFrame, DataFrame]:
    """Preserve seller_id and standardize location information (soft checks
    only - all verified clean: 0 bad zips, 0 bad states, 0 null cities)."""
    df = trim_and_nullify_strings(spark.read.table(f"{BRONZE}.neon_sellers"))
    df, q1 = drop_null_critical(df, ["seller_id"], "neon_sellers", "postgres_neon")
    df, q2 = deduplicate(df, ["seller_id"], "neon_sellers", "postgres_neon")
    df, q3 = flag_invalid_string(df, "seller_zip_code_prefix", "^[0-9]{4,5}$",
                                 "neon_sellers", "postgres_neon", record_id=F.col("seller_id"))
    df, q4 = flag_invalid_string(df, "seller_state", "^[A-Za-z]{2}$",
                                 "neon_sellers", "postgres_neon", record_id=F.col("seller_id"))
    silver = standardize_provenance(df, "postgres_neon").select(
        "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state",
        "source_system", "source_file", "ingestion_timestamp", "is_synthetic",
    )
    return silver, _union_frames([q1, q2, q3, q4])


def _customers_transform() -> Tuple[DataFrame, DataFrame]:
    """One row per Olist customer_id (primary key), enriched with the VERIFIED
    Salesforce mapping (contact.LastName == customer_id for 100% of contacts).
    customer_unique_id is preserved as a column but NULL: no Bronze source
    provides it. Every Salesforce contact id survives - primary in the row,
    duplicates in quarantine."""
    orders_src = spark.read.table(f"{BRONZE}.neon_orders")
    contact_src = spark.read.table(f"{BRONZE}.contact")

    # Olist master entity: one row per distinct customer_id found in orders (99,441 verified).
    olist_customers = orders_src.select(F.trim("customer_id").alias("customer_id")).distinct()

    # Salesforce contacts: only populated business fields.
    contacts = (contact_src.select(
        F.trim("Id").alias("sf_contact_id"),
        F.trim("LastName").alias("customer_id"),       # VERIFIED: matches Olist customer_id 100%
        F.trim("MailingCity").alias("sf_mailing_city"),
        F.trim("MailingState").alias("sf_mailing_state"),
        F.trim("MailingPostalCode").alias("sf_mailing_postal_code"),
        F.trim("MailingCountry").alias("sf_mailing_country"),
        F.trim("AccountId").alias("sf_account_id"),
        F.col("IsDeleted").alias("sf_is_deleted"),
        F.col("CreatedDate").alias("sf_contact_created_at"),
    ))

    # CRITICAL: soft-deleted contacts are quarantined and excluded (0 verified today).
    deleted_q = log_quarantine(
        contacts.filter(F.coalesce(F.col("sf_is_deleted"), F.lit(False)) == True).drop("sf_is_deleted"),
        "contact", "salesforce", "soft_deleted_record",
        "Salesforce IsDeleted = true; excluded from Silver", "CRITICAL",
        record_id=F.col("sf_contact_id"))
    active_contacts = contacts.filter(~(F.coalesce(F.col("sf_is_deleted"), F.lit(False)) == True))

    # CRITICAL: contacts referencing an unknown Olist customer_id are quarantined (0 verified).
    matched_contacts, fk_q = fk_filter(active_contacts, "customer_id", olist_customers, "customer_id",
                                       "contact", "salesforce", record_id=F.col("sf_contact_id"))

    # Duplicate contacts: verified exactly 2 rows per customer with identical attributes.
    # Keep a deterministic primary (lowest sf_contact_id); preserve the secondary in quarantine.
    _w = Window.partitionBy("customer_id").orderBy("sf_contact_id")
    ranked_contacts = (matched_contacts
                       .withColumn("sf_contact_count", F.count(F.lit(1)).over(_w))
                       .withColumn("sf_contact_rank", F.row_number().over(_w)))
    dup_q = log_quarantine(
        ranked_contacts.filter(F.col("sf_contact_rank") > 1).drop("sf_contact_rank"),
        "contact", "salesforce", "duplicate_contact_mapping",
        "Customer has multiple Salesforce contacts; deterministic primary kept, this contact record preserved here",
        "INFO", record_id=F.concat_ws("|", F.col("customer_id"), F.col("sf_contact_id")))
    primary_contacts = ranked_contacts.filter(F.col("sf_contact_rank") == 1).drop("sf_contact_rank")

    # INFO summary (lazy counts): unreliable Salesforce fields are preserved but
    # NOT promoted to canonical columns.
    sf_counts = active_contacts.agg(
        F.count(F.when(F.col("sf_mailing_state").isNotNull(), F.lit(1))).alias("filled"),
        F.count(F.lit(1)).alias("total"))
    unreliable_q = sf_counts.select(
        F.lit("contact").alias("source_table"),
        F.lit("salesforce").alias("source_system"),
        F.lit("SUMMARY").alias("record_identifier"),
        F.lit("INFO").alias("severity"),
        F.lit("unreliable_source_field").alias("error_type"),
        F.concat(
            F.lit("MailingState holds non-Brazilian states and MailingCountry is uniformly 'India'; "
                  "kept raw as sf_mailing_state / sf_mailing_country and not promoted to canonical customer "
                  "columns (affected rows: "),
            (F.col("filled") + F.col("total")).cast("string"), F.lit(")")).alias("error_description"),
        F.current_timestamp().alias("quarantine_timestamp"),
        F.lit(None).cast("string").alias("original_record"))

    silver = (olist_customers
              .join(primary_contacts.drop("sf_is_deleted"), "customer_id", "left")
              .withColumn("has_salesforce_contact", F.col("sf_contact_id").isNotNull())
              .withColumn("customer_unique_id", F.lit(None).cast("string"))   # reserved - not in any Bronze source
              .withColumn("customer_city", F.col("sf_mailing_city"))           # only available source; verified Brazilian cities
              .withColumn("customer_zip_code_prefix", F.col("sf_mailing_postal_code"))
              .withColumn("source_system", F.when(F.col("has_salesforce_contact"), F.lit("olist+salesforce"))
                          .otherwise(F.lit("olist")))
              .select(
                  "customer_id", "customer_unique_id", "customer_city", "customer_zip_code_prefix",
                  "has_salesforce_contact", "sf_contact_id", "sf_contact_count", "sf_account_id",
                  "sf_mailing_state", "sf_mailing_country", "sf_contact_created_at",
                  "source_system",
                  F.lit(None).cast("string").alias("source_file"),
                  F.lit(None).cast("timestamp").alias("ingestion_timestamp"),
                  F.lit(False).alias("is_synthetic"),
              ))
    return silver, _union_frames([deleted_q, fk_q, dup_q, unreliable_q])


def _order_items_transform() -> Tuple[DataFrame, DataFrame]:
    """Preserve order_id/product_id/seller_id, enforce the verified composite
    primary key (order_id, order_item_id), guarantee referential integrity to
    orders, products and sellers, and check price/freight values."""
    df_orders = spark.read.table("orders")
    df_products = spark.read.table("products")
    df_sellers = spark.read.table("sellers")

    df = trim_and_nullify_strings(spark.read.table(f"{BRONZE}.neon_order_items"))
    df, q1 = drop_null_critical(df, ["order_id", "order_item_id", "product_id", "seller_id"],
                                "neon_order_items", "postgres_neon")
    df, q2 = deduplicate(df, ["order_id", "order_item_id"], "neon_order_items", "postgres_neon")
    df, q3 = fk_filter(df, "order_id", df_orders, "order_id", "neon_order_items", "postgres_neon",
                       record_id=F.concat_ws("|", F.col("order_id"), F.col("order_item_id").cast("string")))
    df, q4 = fk_filter(df, "product_id", df_products, "product_id", "neon_order_items", "postgres_neon",
                       record_id=F.col("product_id"))
    df, q5 = fk_filter(df, "seller_id", df_sellers, "seller_id", "neon_order_items", "postgres_neon",
                       record_id=F.col("seller_id"))
    # WARNING + sanitize: negative price/freight would be invalid (0 verified) - row kept.
    df, q6 = sanitize_numeric(df, "price", F.col("price") >= 0, "neon_order_items",
                              "postgres_neon", record_id=F.col("order_id"))
    df, q7 = sanitize_numeric(df, "freight_value", F.col("freight_value") >= 0,
                              "neon_order_items", "postgres_neon", record_id=F.col("order_id"))
    silver = standardize_provenance(df, "postgres_neon").select(
        "order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date",
        "price", "freight_value",
        "source_system", "source_file", "ingestion_timestamp", "is_synthetic",
    )
    return silver, _union_frames([q1, q2, q3, q4, q5, q6, q7])


def _order_payments_transform() -> Tuple[DataFrame, DataFrame]:
    """Preserve order_id, cast the all-string CSV columns to proper types,
    validate payment_type/value/installments, support multiple payments per
    order (verified composite PK: order_id + payment_sequential)."""
    df = trim_and_nullify_strings(spark.read.table(f"{BRONZE}.bronze_order_payments"))
    df, q1 = drop_null_critical(df, ["order_id"], "bronze_order_payments", "olist_csv")

    # CRITICAL: payment_sequential is part of the primary key - unparseable rows
    # are excluded (0 verified today; guards against future corrupted loads).
    bad_seq = df.filter(F.col("payment_sequential").isNull()
                       | ~F.col("payment_sequential").rlike("^[0-9]+$"))
    q2 = log_quarantine(bad_seq, "bronze_order_payments", "olist_csv", "unparseable_key",
                        "payment_sequential is not an integer; row excluded from Silver", "CRITICAL",
                        record_id=F.col("order_id"))
    df = (df.filter(F.col("payment_sequential").isNotNull()
                    & F.col("payment_sequential").rlike("^[0-9]+$"))
            .withColumn("payment_sequential", F.col("payment_sequential").cast("int")))

    df, q3 = deduplicate(df, ["order_id", "payment_sequential"], "bronze_order_payments", "olist_csv")
    # WARNING + NULL: unparseable numeric payloads (0 verified) - row kept.
    df, q4 = cast_string_to_numeric(df, "payment_installments", "int", "^[0-9]+$",
                                    "bronze_order_payments", "olist_csv", record_id=F.col("order_id"))
    df, q5 = cast_string_to_numeric(df, "payment_value", "decimal(12,2)", r"^[0-9]+(\.[0-9]+)?$",
                                     "bronze_order_payments", "olist_csv", record_id=F.col("order_id"))
    df, q6 = flag_categorical(df, "payment_type", PAYMENT_TYPES, "bronze_order_payments",
                              "olist_csv", severity="WARNING", record_id=F.col("order_id"))
    df, q7 = sanitize_numeric(df, "payment_value", F.col("payment_value") >= 0,
                              "bronze_order_payments", "olist_csv", record_id=F.col("order_id"))
    df, q8 = sanitize_numeric(df, "payment_installments", F.col("payment_installments") >= 0,
                              "bronze_order_payments", "olist_csv", record_id=F.col("order_id"))

    # Referential integrity to orders - CRITICAL exclusion (0 verified).
    df_orders = spark.read.table("orders")
    df, q9 = fk_filter(df, "order_id", df_orders, "order_id",
                      "bronze_order_payments", "olist_csv", record_id=F.col("order_id"))

    silver = standardize_provenance(df, "olist_csv").select(
        "order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value",
        "source_system", "source_file", "ingestion_timestamp", "is_synthetic",
    )
    return silver, _union_frames([q1, q2, q3, q4, q5, q6, q7, q8, q9])


def _order_reviews_transform() -> Tuple[DataFrame, DataFrame]:
    """Quarantine column-corrupted rows, use the verified composite PK
    (review_id, order_id), validate scores 1-5, parse string timestamps
    (try_to_timestamp: shifted comment text becomes NULL, row kept), and
    normalize blank comments to NULL."""
    df = trim_and_nullify_strings(spark.read.table(f"{BRONZE}.bronze_order_reviews"))

    # CRITICAL: verified 26 rows fail (16 column-shifted from embedded quotes/newlines
    # in comments plus 10 NULL scores). The row identity itself is untrustworthy.
    corrupt = df.filter(F.col("review_score").isNull() | ~F.col("review_score").rlike("^[1-5]$"))
    q1 = log_quarantine(corrupt, "bronze_order_reviews", "olist_csv", "corrupted_record",
                        "review_score is NULL or not 1-5 (column misalignment in source CSV); row excluded and preserved here",
                        "CRITICAL", record_id=F.col("order_id"))
    df = (df.filter(F.col("review_score").isNotNull() & F.col("review_score").rlike("^[1-5]$"))
            .withColumn("review_score", F.col("review_score").cast("int")))

    df, q2 = drop_null_critical(df, ["review_id", "order_id"], "bronze_order_reviews", "olist_csv")
    df, q3 = deduplicate(df, ["review_id", "order_id"], "bronze_order_reviews", "olist_csv")

    # WARNING: unparseable timestamps become NULL, row kept (73 verified creation-date
    # values contain shifted comment text; 18 NULL creations; 20 NULL answers).
    _rid = F.concat_ws("|", F.col("review_id"), F.col("order_id"))
    df, q4 = parse_timestamp_col(df, "review_creation_date", "bronze_order_reviews", "olist_csv",
                                  record_id=_rid)
    df, q5 = parse_timestamp_col(df, "review_answer_timestamp", "bronze_order_reviews", "olist_csv",
                                 record_id=_rid)
    # Blank comment title/message were already turned into NULL by trim_and_nullify_strings.

    # Referential integrity to orders - CRITICAL exclusion (0 verified).
    df_orders = spark.read.table("orders")
    df, q6 = fk_filter(df, "order_id", df_orders, "order_id", "bronze_order_reviews", "olist_csv",
                      record_id=_rid)

    silver = standardize_provenance(df, "olist_csv").select(
        "review_id", "order_id", "review_score", "review_comment_title", "review_comment_message",
        "review_creation_date", "review_answer_timestamp",
        "source_system", "source_file", "ingestion_timestamp", "is_synthetic",
    )
    return silver, _union_frames([q1, q2, q3, q4, q5, q6])


def _geolocation_transform() -> Tuple[DataFrame, DataFrame]:
    """Validate postal codes and coordinates, cast strings to numeric types,
    and remove ONLY legitimate duplicates (verified: 261,831 exact full-row
    duplicates). Business key = all five location columns (no single natural
    key - one zip prefix legitimately covers multiple coordinates)."""
    df = trim_and_nullify_strings(spark.read.table(f"{BRONZE}.bronze_geolocation"))
    df, q1 = drop_null_critical(df, ["geolocation_zip_code_prefix"], "bronze_geolocation", "olist_csv")

    # CRITICAL: coordinates must be numeric and within global ranges (0 verified rows).
    coord_ok = (
        F.col("geolocation_lat").isNotNull() & F.col("geolocation_lat").rlike(r"^-?[0-9]+(\.[0-9]+)?$")
        & F.col("geolocation_lat").cast("double").between(-90, 90)
        & F.col("geolocation_lng").isNotNull() & F.col("geolocation_lng").rlike(r"^-?[0-9]+(\.[0-9]+)?$")
        & F.col("geolocation_lng").cast("double").between(-180, 180)
    )
    q2 = log_quarantine(df.filter(~coord_ok), "bronze_geolocation", "olist_csv", "invalid_coordinates",
                        "geolocation_lat/lng unparseable or out of range; row excluded and preserved here",
                        "CRITICAL", record_id=F.col("geolocation_zip_code_prefix"))
    df = (df.filter(coord_ok)
          .withColumn("geolocation_lat", F.col("geolocation_lat").cast("double"))
          .withColumn("geolocation_lng", F.col("geolocation_lng").cast("double")))

    # Soft checks (WARNING, rows kept): zip format and 2-letter state (0 verified failures).
    df, q3 = flag_invalid_string(df, "geolocation_zip_code_prefix", "^[0-9]{4,5}$",
                                 "bronze_geolocation", "olist_csv",
                                 record_id=F.col("geolocation_zip_code_prefix"))
    df, q4 = flag_invalid_string(df, "geolocation_state", "^[A-Za-z]{2}$",
                                 "bronze_geolocation", "olist_csv",
                                 record_id=F.col("geolocation_zip_code_prefix"))

    df, q5 = deduplicate(
        df,
        ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng",
         "geolocation_city", "geolocation_state"],
        "bronze_geolocation", "olist_csv")

    silver = standardize_provenance(df, "olist_csv").select(
        "geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng",
        "geolocation_city", "geolocation_state",
        "source_system", "source_file", "ingestion_timestamp", "is_synthetic",
    )
    return silver, _union_frames([q1, q2, q3, q4, q5])


def _category_translation_transform() -> Tuple[DataFrame, DataFrame]:
    """Standardize the Portuguese/English category names (trim, blank -> NULL)
    and guarantee one mapping per Portuguese category (verified: 71 rows)."""
    df = trim_and_nullify_strings(spark.read.table(f"{BRONZE}.bronze_category_translation"))
    df, q1 = drop_null_critical(df, ["product_category_name", "product_category_name_english"],
                                "bronze_category_translation", "olist_csv")
    df, q2 = deduplicate(df, ["product_category_name"], "bronze_category_translation", "olist_csv")
    silver = standardize_provenance(df, "olist_csv").select(
        "product_category_name", "product_category_name_english",
        "source_system", "source_file", "ingestion_timestamp", "is_synthetic",
    )
    return silver, _union_frames([q1, q2])


# ---------------------------------------------------------------------------
# Silver datasets (materialized views, published to ecommerce_analytics.silver)
# ---------------------------------------------------------------------------

@dp.materialized_view(
    comment="Silver orders: one row per verified order_id (postgres_neon), validated status/timestamps.")
@dp.expect_all({
    "valid_order_status": f"order_status IN {_STATUS_IN}",
    "delivered_not_before_purchase": ("order_delivered_customer_date IS NULL OR order_purchase_timestamp IS NULL "
                                      "OR order_delivered_customer_date >= order_purchase_timestamp"),
})
def orders():
    silver, _ = _orders_transform()
    return silver


@dp.materialized_view(
    comment="Silver products: one row per verified product_id; source column-name typos fixed; "
            "invalid dimensions/weight sanitized to NULL (row kept).")
@dp.expect_all({
    "positive_weight": "product_weight_g IS NULL OR product_weight_g > 0",
    "positive_length": "product_length_cm IS NULL OR product_length_cm > 0",
    "positive_height": "product_height_cm IS NULL OR product_height_cm > 0",
    "positive_width": "product_width_cm IS NULL OR product_width_cm > 0",
})
def products():
    silver, _ = _products_transform()
    return silver


@dp.materialized_view(
    comment="Silver sellers: one row per verified seller_id with standardized location fields.")
@dp.expect_all({
    "zip_code_format": "seller_zip_code_prefix RLIKE '^[0-9]{4,5}$'",
    "state_code_format": "seller_state RLIKE '^[A-Za-z]{2}$'",
})
def sellers():
    silver, _ = _sellers_transform()
    return silver


@dp.materialized_view(
    comment="Silver customers: one row per Olist customer_id (PK), enriched with the verified "
            "Salesforce contact mapping (primary contact only). customer_unique_id reserved as NULL.")
@dp.expect("customer_id_present", "customer_id IS NOT NULL")
def customers():
    silver, _ = _customers_transform()
    return silver


@dp.materialized_view(
    comment="Silver order_items: verified composite PK (order_id, order_item_id) with referential "
            "integrity to orders, products and sellers enforced.")
@dp.expect_all({
    "non_null_keys": ("order_id IS NOT NULL AND order_item_id IS NOT NULL "
                       "AND product_id IS NOT NULL AND seller_id IS NOT NULL"),
    "price_nonnegative": "price IS NULL OR price >= 0",
    "freight_nonnegative": "freight_value IS NULL OR freight_value >= 0",
})
def order_items():
    silver, _ = _order_items_transform()
    return silver


@dp.materialized_view(
    comment="Silver order_payments: verified composite PK (order_id, payment_sequential); all-string "
            "CSV payloads cast to typed columns.")
@dp.expect_all({
    "payment_type_known": f"payment_type IS NULL OR payment_type IN {_PAYMENT_IN}",
    "payment_value_nonnegative": "payment_value IS NULL OR payment_value >= 0",
    "installments_nonnegative": "payment_installments IS NULL OR payment_installments >= 0",
})
def order_payments():
    silver, _ = _order_payments_transform()
    return silver


@dp.materialized_view(
    comment="Silver order_reviews: verified composite PK (review_id, order_id); column-corrupted "
            "source rows quarantined; timestamps parsed with try_to_timestamp (invalid -> NULL).")
@dp.expect_all({
    "review_score_valid": "review_score BETWEEN 1 AND 5",
    "keys_present": "review_id IS NOT NULL AND order_id IS NOT NULL",
})
def order_reviews():
    silver, _ = _order_reviews_transform()
    return silver


@dp.materialized_view(
    comment="Silver geolocation: validated coordinates (lat/lng ranges) and deduplicated on all "
            "five location columns (verified 261,831 exact duplicates removed).")
@dp.expect_all({
    "lat_in_range": "geolocation_lat BETWEEN -90 AND 90",
    "lng_in_range": "geolocation_lng BETWEEN -180 AND 180",
    "zip_code_format": "geolocation_zip_code_prefix RLIKE '^[0-9]{4,5}$'",
    "state_code_format": "geolocation_state RLIKE '^[A-Za-z]{2}$'",
})
def geolocation():
    silver, _ = _geolocation_transform()
    return silver


@dp.materialized_view(
    comment="Silver category_translation: one mapping per Portuguese product category (verified 71 rows).")
@dp.expect("complete_mapping", "product_category_name IS NOT NULL AND product_category_name_english IS NOT NULL")
def category_translation():
    silver, _ = _category_translation_transform()
    return silver


@dp.materialized_view(
    comment="Audit log of every CRITICAL exclusion, WARNING sanitization and INFO observation from "
            "the Silver transforms; full recompute each update (matches the notebook's full-overwrite "
            "semantics). Quarantined originals are preserved as JSON.")
def quarantine_records():
    frames = [
        _customers_transform(),
        _orders_transform(),
        _order_items_transform(),
        _products_transform(),
        _sellers_transform(),
        _geolocation_transform(),
        _order_payments_transform(),
        _order_reviews_transform(),
        _category_translation_transform(),
    ]
    return _union_frames([f[1] for f in frames])
