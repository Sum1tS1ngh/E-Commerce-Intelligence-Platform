"""
Silver -> Gold transformations for the `olist_tranformation` pipeline.

Gold layer: dimensional star schema for e-commerce analytics (Olist dataset),
built from the verified Silver layer (profiled 2026-12-13). Published to
ecommerce_analytics.gold as pipeline-owned materialized views; refresh and
Silver->Dimensions->Facts->Validation dependency ordering are handled by the
pipeline automatically.

Star schema (design approved by the user on 2026-12-13):

  Dimensions: dim_customer, dim_product, dim_seller, dim_calendar, dim_location
  Facts:      fact_sales (order-item grain), fact_orders (order grain),
              fact_payments (payment grain), fact_reviews (review grain)
  Audit:      gold_validation_results (grain / key / FK / revenue reconciliation)

Modelling decisions (verified against Silver, never assumed):
  * Surrogate keys = xxhash64(business key): deterministic and stable across
    rebuilds. NULL business key -> NULL surrogate key (never a fake hash).
  * dim_customer grain is customer_id, NOT customer_unique_id: the reserved
    customer_unique_id column is 100% NULL in Silver (no Olist customers
    source exists), so it is carried as a reserved attribute only. In this
    dataset customer_id is also 1:1 with orders, so cross-order repeat-
    customer analysis is not possible yet - the column is ready the day the
    source provides values.
  * Silver customers has no customer_state column; sf_mailing_state is kept
    RAW (source is unreliable - mostly NULL / Indian states). 49,442 of
    99,441 customers have NULL city/zip (no Salesforce contact); location_key
    is NULL for them rather than fabricated.
  * dim_location grain is one row per zip-code prefix (19,015 prefixes from
    738,332 Silver points): modal (most frequent) city and state per prefix,
    mean lat/lng, point_count and is_multi_city flag (8,558 prefixes map to
    more than one city). This is the only fan-out-safe way to join
    coordinates; coordinates are never arbitrarily attached in facts.
  * dim_calendar covers 2016-01-01..2018-12-31: actual timestamps span
    2016-09-04 (first purchase) .. 2018-11-12 (latest estimated delivery), so
    full calendar years keep every time slice complete.
  * fact_sales keeps the order-item grain exactly (112,650 rows). Payments
    and reviews are NEVER joined into it - fact_payments / fact_reviews hold
    those grains. All fact->dimension joins are 1:1, so no row multiplication;
    LEFT JOINs keep rows and warn-level expectations surface any missing key
    instead of silently dropping records.
  * Gold tables exclude Silver provenance columns (source_system,
    source_file, ingestion_timestamp, is_synthetic): Gold is business-ready
    data; provenance and quarantine remain owned by Silver.
"""

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

CATALOG = "ecommerce_analytics"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

# Calendar dimension range: full calendar years covering every Silver
# timestamp (verified: purchases 2016-09-04..2018-10-17, estimated
# deliveries to 2018-11-12, review answers to 2018-10-29).
CALENDAR_START = "2016-01-01"
CALENDAR_DAYS = 1096  # 2016 (leap year) + 2017 + 2018

# Rough continental-Brazil bounding box (warn-level sanity check only;
# Silver already validated coordinates).
_BR_LAT = "latitude IS NULL OR latitude BETWEEN -34.0 AND 6.0"
_BR_LNG = "longitude IS NULL OR longitude BETWEEN -74.0 AND -34.0"


# ---------------------------------------------------------------------------
# Shared helpers (pure, lazy DataFrame functions)
# ---------------------------------------------------------------------------

def surrogate_key(col_name: str) -> Column:
    """Deterministic surrogate key: xxhash64 of the business key.
    NULL business key -> NULL key (never a hash of nothing)."""
    return F.when(F.col(col_name).isNotNull(), F.xxhash64(F.col(col_name)))


def purchase_date_key(ts_col: str) -> Column:
    """yyyymmdd integer date key matching dim_calendar.date_key."""
    return F.date_format(ts_col, "yyyyMMdd").cast("int")


# ---------------------------------------------------------------------------
# SECTION 1 - GOLD DIMENSIONS
# (built first; facts depend on them)
# ---------------------------------------------------------------------------

@dp.materialized_view(
    name=f"{GOLD}.dim_calendar",
    comment=(
        "Gold calendar dimension, one row per date. Range 2016-01-01..2018-12-31 "
        "(full calendar years covering all Silver timestamps). date_key = yyyymmdd. "
        "weekday is ISO (Mon=1..Sun=7); is_weekend covers Saturday/Sunday."
    ),
)
def dim_calendar():
    days = (
        spark.range(CALENDAR_DAYS)
        .select(F.expr(f"date_add(DATE'{CALENDAR_START}', CAST(id AS INT))").alias("full_date"))
    )
    d = F.col("full_date")
    return days.select(
        F.date_format(d, "yyyyMMdd").cast("int").alias("date_key"),
        d.cast("date").alias("full_date"),
        F.dayofmonth(d).alias("day"),
        (((F.dayofweek(d) + 5) % 7) + 1).alias("weekday"),  # ISO: Mon=1..Sun=7
        F.date_format(d, "EEEE").alias("weekday_name"),
        F.weekofyear(d).alias("week"),
        F.month(d).alias("month"),
        F.date_format(d, "MMMM").alias("month_name"),
        F.quarter(d).alias("quarter"),
        F.year(d).alias("year"),
        F.dayofweek(d).isin(1, 7).alias("is_weekend"),
    )


@dp.materialized_view(
    name=f"{GOLD}.dim_location",
    comment=(
        "Gold geographic dimension, one row per zip-code prefix (19,015 prefixes). "
        "Modal (most frequent) city/state per prefix, mean lat/lng, point_count and "
        "is_multi_city flag - 8,558 prefixes legitimately span several cities; ties "
        "broken alphabetically. Coordinates are never attached to customers/sellers "
        "beyond this dimension."
    ),
)
@dp.expect_all({
    "zip_prefix_not_null": "zip_code_prefix IS NOT NULL",
    "latitude_in_brazil": _BR_LAT,
    "longitude_in_brazil": _BR_LNG,
})
def dim_location():
    geo = spark.read.table(f"{SILVER}.geolocation")

    # Modal city (ties broken alphabetically) - most frequent per prefix.
    city_counts = geo.groupBy("geolocation_zip_code_prefix", "geolocation_city") \
        .agg(F.count(F.lit(1)).alias("n"))
    w_city = (Window.partitionBy("geolocation_zip_code_prefix")
              .orderBy(F.desc("n"), F.col("geolocation_city")))
    modal_city = (city_counts.withColumn("rk", F.row_number().over(w_city))
                  .filter("rk = 1")
                  .select(F.col("geolocation_zip_code_prefix").alias("__zip"),
                          F.col("geolocation_city").alias("city")))

    # Modal state, same rule.
    state_counts = geo.groupBy("geolocation_zip_code_prefix", "geolocation_state") \
        .agg(F.count(F.lit(1)).alias("n"))
    w_state = (Window.partitionBy("geolocation_zip_code_prefix")
               .orderBy(F.desc("n"), F.col("geolocation_state")))
    modal_state = (state_counts.withColumn("rk", F.row_number().over(w_state))
                   .filter("rk = 1")
                   .select(F.col("geolocation_zip_code_prefix").alias("__zip"),
                           F.col("geolocation_state").alias("state")))

    coords = (geo.groupBy("geolocation_zip_code_prefix")
              .agg(F.count(F.lit(1)).alias("point_count"),
                   F.count_distinct("geolocation_city").alias("distinct_city_count"),
                   F.round(F.avg("geolocation_lat"), 6).alias("latitude"),
                   F.round(F.avg("geolocation_lng"), 6).alias("longitude")))

    return (coords
            .join(modal_city, coords.geolocation_zip_code_prefix == modal_city.__zip)
            .join(modal_state, coords.geolocation_zip_code_prefix == modal_state.__zip)
            .select(
                surrogate_key("geolocation_zip_code_prefix").alias("location_key"),
                F.col("geolocation_zip_code_prefix").alias("zip_code_prefix"),
                "city", "state", "latitude", "longitude", "point_count",
                (F.col("distinct_city_count") > 1).alias("is_multi_city"),
                "distinct_city_count",
            ))


@dp.materialized_view(
    name=f"{GOLD}.dim_customer",
    comment=(
        "Gold customer dimension. Grain: one row per customer_id (the order-level "
        "Olist customer reference). customer_unique_id is a reserved attribute and "
        "is currently 100% NULL in Silver - it is NOT interchangeable with "
        "customer_id. 49,442 of 99,441 customers (no Salesforce contact) have NULL "
        "city/zip and therefore NULL location_key; nothing is fabricated. "
        "sf_mailing_state / sf_mailing_country are RAW and unreliable (kept for "
        "traceability, do not use for analysis)."
    ),
)
@dp.expect_all({
    "customer_id_not_null": "customer_id IS NOT NULL",
    "surrogate_key_not_null": "customer_key IS NOT NULL",
})
def dim_customer():
    cust = spark.read.table(f"{SILVER}.customers")
    loc = spark.read.table(f"{GOLD}.dim_location").select("zip_code_prefix", "location_key")
    return (cust
            .join(loc, cust.customer_zip_code_prefix == loc.zip_code_prefix, "left")
            .select(
                surrogate_key("customer_id").alias("customer_key"),
                "customer_id",
                "customer_unique_id",  # reserved - 100% NULL today
                "customer_city",
                "customer_zip_code_prefix",
                "location_key",  # NULL when zip missing or unmatched in geolocation
                "has_salesforce_contact",
                "sf_contact_id",
                "sf_contact_count",
                "sf_account_id",
                "sf_mailing_state",   # RAW, unreliable
                "sf_mailing_country",  # RAW, unreliable
                "sf_contact_created_at",
            ))


@dp.materialized_view(
    name=f"{GOLD}.dim_product",
    comment=(
        "Gold product dimension, one row per product_id. English category comes from "
        "silver.category_translation; it is NULL for 623 known products (610 with "
        "no category, 13 untranslated) - rows are kept, never dropped. "
        "product_volume_cm3 is derived from length*height*width when all present."
    ),
)
@dp.expect_all({
    "product_id_not_null": "product_id IS NOT NULL",
    "surrogate_key_not_null": "product_key IS NOT NULL",
    "nonneg_weight": "product_weight_g IS NULL OR product_weight_g >= 0",
})
def dim_product():
    prod = spark.read.table(f"{SILVER}.products")
    tr = spark.read.table(f"{SILVER}.category_translation")
    dims_ok = (F.col("product_length_cm").isNotNull()
               & F.col("product_height_cm").isNotNull()
               & F.col("product_width_cm").isNotNull())
    return (prod.join(tr, "product_category_name", "left")
            .select(
                surrogate_key("product_id").alias("product_key"),
                "product_id",
                "product_category_name",
                "product_category_name_english",  # NULL for the 623 known cases
                "product_name_length",
                "product_description_length",
                "product_photos_qty",
                "product_weight_g",
                "product_length_cm",
                "product_height_cm",
                "product_width_cm",
                F.when(dims_ok, (F.col("product_length_cm")
                                 * F.col("product_height_cm")
                                 * F.col("product_width_cm"))).alias("product_volume_cm3"),
            ))


@dp.materialized_view(
    name=f"{GOLD}.dim_seller",
    comment=(
        "Gold seller dimension, one row per seller_id, with city/state/zip and "
        "location_key into dim_location (NULL for the 7 seller zips with no "
        "geolocation match)."
    ),
)
@dp.expect_all({
    "seller_id_not_null": "seller_id IS NOT NULL",
    "surrogate_key_not_null": "seller_key IS NOT NULL",
})
def dim_seller():
    sel = spark.read.table(f"{SILVER}.sellers")
    loc = spark.read.table(f"{GOLD}.dim_location").select("zip_code_prefix", "location_key")
    return (sel
            .join(loc, sel.seller_zip_code_prefix == loc.zip_code_prefix, "left")
            .select(
                surrogate_key("seller_id").alias("seller_key"),
                "seller_id",
                "seller_city",
                "seller_state",
                "seller_zip_code_prefix",
                "location_key",
            ))


# ---------------------------------------------------------------------------
# SECTION 2 - GOLD FACTS
# (facts reference dimensions by surrogate key; all joins are 1:1 so the
#  grain of every fact is preserved exactly)
# ---------------------------------------------------------------------------

@dp.materialized_view(
    name=f"{GOLD}.fact_sales",
    comment=(
        "Central sales fact, grain: one row per (order_id, order_item_id) = 112,650 "
        "rows. Merchandise revenue = SUM(price); freight revenue = SUM(freight_value); "
        "gross item value = SUM(item_total) = price + freight. Payments and reviews are "
        "never joined here (separate facts) so sales values can never be multiplied. "
        "LEFT JOINs to orders/dimensions preserve rows; expectations surface missing keys."
    ),
)
@dp.expect_all({
    "item_pk_not_null": "order_id IS NOT NULL AND order_item_id IS NOT NULL",
    "customer_key_not_null": "customer_key IS NOT NULL",
    "product_key_not_null": "product_key IS NOT NULL",
    "seller_key_not_null": "seller_key IS NOT NULL",
    "nonneg_price": "price IS NOT NULL AND price >= 0",
    "nonneg_freight": "freight_value IS NOT NULL AND freight_value >= 0",
    "item_total_consistent": "item_total = price + freight_value",
})
def fact_sales():
    items = spark.read.table(f"{SILVER}.order_items")
    orders = (spark.read.table(f"{SILVER}.orders")
              .select("order_id", "customer_id", "order_status", "order_purchase_timestamp"))
    dcust = spark.read.table(f"{GOLD}.dim_customer").select("customer_id", "customer_key")
    dprod = spark.read.table(f"{GOLD}.dim_product").select("product_id", "product_key")
    dsel = spark.read.table(f"{GOLD}.dim_seller").select("seller_id", "seller_key")
    return (items
            .join(orders, "order_id", "left")
            .join(dcust, "customer_id", "left")
            .join(dprod, "product_id", "left")
            .join(dsel, "seller_id", "left")
            .select(
                "order_id",
                "order_item_id",
                "customer_id",      # order-level business reference (degenerate)
                "customer_key",
                "product_id",       # degenerate business identifiers preserved
                "product_key",
                "seller_id",
                "seller_key",
                "order_status",     # order-level attribute at item grain
                "order_purchase_timestamp",
                purchase_date_key("order_purchase_timestamp").alias("purchase_date_key"),
                "shipping_limit_date",
                "price",
                "freight_value",
                (F.col("price") + F.col("freight_value")).alias("item_total"),
            ))


@dp.materialized_view(
    name=f"{GOLD}.fact_orders",
    comment=(
        "Order fact, grain: one row per order_id (99,441 rows). All five original "
        "Olist timestamps are preserved as-is; derived delivery analytics: "
        "is_delivered, is_canceled_or_unavailable, actual/estimated delivery days, "
        "delivery_delay_days (positive = later than estimated) and is_late_delivery. "
        "Missing delivery dates (2,965 non-delivered orders) stay NULL - never invented."
    ),
)
@dp.expect_all({
    "order_id_not_null": "order_id IS NOT NULL",
    "customer_key_not_null": "customer_key IS NOT NULL",
    "purchase_ts_not_null": "order_purchase_timestamp IS NOT NULL",
})
def fact_orders():
    orders = spark.read.table(f"{SILVER}.orders")
    dcust = spark.read.table(f"{GOLD}.dim_customer").select("customer_id", "customer_key")
    delivered = F.col("order_status") == "delivered"
    cancelled = F.col("order_status").isin("canceled", "unavailable")
    has_deliv = F.col("order_delivered_customer_date").isNotNull()
    return (orders.join(dcust, "customer_id", "left")
            .select(
                "order_id",
                "customer_id",
                "customer_key",
                "order_status",
                "order_purchase_timestamp",
                purchase_date_key("order_purchase_timestamp").alias("purchase_date_key"),
                "order_approved_at",
                "order_delivered_carrier_date",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
                delivered.alias("is_delivered"),
                cancelled.alias("is_canceled_or_unavailable"),
                F.datediff("order_delivered_customer_date", "order_purchase_timestamp")
                    .alias("actual_delivery_days"),
                F.datediff("order_estimated_delivery_date", "order_purchase_timestamp")
                    .alias("estimated_delivery_days"),
                F.datediff("order_delivered_customer_date", "order_estimated_delivery_date")
                    .alias("delivery_delay_days"),
                (delivered & has_deliv
                 & (F.datediff("order_delivered_customer_date", "order_estimated_delivery_date") > 0))
                    .alias("is_late_delivery"),
            ))


@dp.materialized_view(
    name=f"{GOLD}.fact_payments",
    comment=(
        "Payment fact, grain: one row per (order_id, payment_sequential) = 103,886 "
        "rows. Payment values are calculated independently from order-item revenue "
        "and must never be joined onto fact_sales (payment grain differs from item "
        "grain - joining would multiply values). customer_key/purchase_date_key come "
        "from the 1:1 orders join for payment analytics by customer and date."
    ),
)
@dp.expect_all({
    "payment_pk_not_null": "order_id IS NOT NULL AND payment_sequential IS NOT NULL",
    "payment_type_not_null": "payment_type IS NOT NULL",
    "nonneg_payment_value": "payment_value IS NOT NULL AND payment_value >= 0",
    "valid_installments": "payment_installments IS NULL OR payment_installments >= 0",
})
def fact_payments():
    pay = spark.read.table(f"{SILVER}.order_payments")
    orders = (spark.read.table(f"{SILVER}.orders")
              .select("order_id", "customer_id", "order_purchase_timestamp"))
    dcust = spark.read.table(f"{GOLD}.dim_customer").select("customer_id", "customer_key")
    return (pay
            .join(orders, "order_id", "left")
            .join(dcust, "customer_id", "left")
            .select(
                "order_id",
                "payment_sequential",
                "payment_type",
                "payment_installments",
                "payment_value",
                "customer_id",
                "customer_key",
                purchase_date_key("order_purchase_timestamp").alias("purchase_date_key"),
            ))


@dp.materialized_view(
    name=f"{GOLD}.fact_reviews",
    comment=(
        "Review fact, grain: one row per (review_id, order_id) - the verified Silver "
        "composite key (review_id alone repeats 789 times; some orders carry more "
        "than one review). NULL timestamps (91 creation / 40 answer, unparseable in "
        "Silver) are preserved as NULL. has_comment_* flags support review-text "
        "analytics without carrying raw text."
    ),
)
@dp.expect_all({
    "review_pk_not_null": "review_id IS NOT NULL AND order_id IS NOT NULL",
    "valid_score": "review_score BETWEEN 1 AND 5",
    "customer_key_not_null": "customer_key IS NOT NULL",
})
def fact_reviews():
    rev = spark.read.table(f"{SILVER}.order_reviews")
    orders = (spark.read.table(f"{SILVER}.orders")
              .select("order_id", "customer_id", "order_purchase_timestamp"))
    dcust = spark.read.table(f"{GOLD}.dim_customer").select("customer_id", "customer_key")
    return (rev
            .join(orders, "order_id", "left")
            .join(dcust, "customer_id", "left")
            .select(
                "review_id",
                "order_id",
                "review_score",
                "review_creation_date",
                "review_answer_timestamp",
                F.datediff("review_answer_timestamp", "review_creation_date")
                    .alias("review_response_days"),
                F.col("review_comment_title").isNotNull().alias("has_comment_title"),
                F.col("review_comment_message").isNotNull().alias("has_comment_message"),
                "customer_id",
                "customer_key",
                purchase_date_key("order_purchase_timestamp").alias("purchase_date_key"),
            ))


# ---------------------------------------------------------------------------
# SECTION 3 - GOLD VALIDATION
# (grain preservation, key uniqueness, FK integrity and revenue
#  reconciliation against Silver - all lazy aggregations, no actions)
# ---------------------------------------------------------------------------

def _frame(df: DataFrame, check: str, table: str, metric: str,
           value_col: Column, pass_expr: Column) -> DataFrame:
    """One validation row: check/table/metric/value/status."""
    return df.select(
        F.lit(check).alias("check_name"),
        F.lit(table).alias("table_name"),
        F.lit(metric).alias("metric_name"),
        value_col.cast("string").alias("metric_value"),
        F.when(pass_expr, "PASS").otherwise("FAIL").alias("status"),
    )


def _grain_frame(gold_df: DataFrame, silver_df: DataFrame, gold_name: str,
                silver_name: str) -> DataFrame:
    """Gold row count must equal its Silver source row count (no multiplication,
    no silent loss) - the row counts are reported in the metric value."""
    j = (gold_df.agg(F.count(F.lit(1)).alias("g"))
         .crossJoin(silver_df.agg(F.count(F.lit(1)).alias("s"))))
    return _frame(
        j, "grain_row_count_match", gold_name,
        "gold_vs_silver_rows",
        F.concat_ws(" / ", F.col("g"), F.col("s")),
        (F.col("g") - F.col("s")) == 0,
    )


def _dup_frame(df: DataFrame, keys, table: str) -> DataFrame:
    """Primary/business key must be unique - duplicate key groups counted."""
    dups = (df.groupBy(*keys).agg(F.count(F.lit(1)).alias("n"))
            .filter("n > 1")
            .agg(F.count(F.lit(1)).alias("dup_keys")))
    return _frame(dups, "primary_key_uniqueness", table, "duplicate_key_count",
                  F.col("dup_keys"), F.col("dup_keys") == 0)


def _fk_frame(fact_df: DataFrame, fk_col: str, dim_df: DataFrame, dim_col: str,
              fact_name: str) -> DataFrame:
    """Every non-null fact surrogate key must exist in its dimension."""
    orphans = (fact_df.where(f"{fk_col} IS NOT NULL")
               .join(dim_df.select(F.col(dim_col).alias("__k")),
                     F.col(fk_col) == F.col("__k"), "left_anti")
               .agg(F.count(F.lit(1)).alias("orphan_rows")))
    return _frame(orphans, "foreign_key_integrity", fact_name, f"{fk_col}_orphans",
                  F.col("orphan_rows"), F.col("orphan_rows") == 0)


def _sumdiff_frame(gold_df: DataFrame, gold_col: str, silver_df: DataFrame,
                   silver_col: str, table: str, metric: str) -> DataFrame:
    """Revenue reconciliation: SUM(metric) in Gold must equal Silver exactly."""
    j = (gold_df.agg(F.sum(gold_col).alias("g"))
         .crossJoin(silver_df.agg(F.sum(silver_col).alias("s"))))
    return _frame(
        j, "revenue_reconciliation", table, metric,
        F.concat_ws(" / ", F.col("g").cast("string"), F.col("s").cast("string")),
        F.col("g") == F.col("s"),
    )


def _null_keys_frame(df: DataFrame, key_cols, table: str) -> DataFrame:
    """Critical surrogate/business keys must never be NULL in Gold."""
    cond = F.lit(False)
    for c in key_cols:
        cond = cond | F.col(c).isNull()
    n = df.where(cond).agg(F.count(F.lit(1)).alias("null_rows"))
    return _frame(n, "null_critical_keys", table, "rows_with_null_keys",
                  F.col("null_rows"), F.col("null_rows") == 0)


@dp.materialized_view(
    name=f"{GOLD}.gold_validation_results",
    comment=(
        "Gold validation report, one row per check: grain preservation vs Silver row "
        "counts, primary-key uniqueness, fact->dimension FK integrity, null critical "
        "keys, and revenue reconciliation (SUM(price), SUM(freight_value), "
        "SUM(item_total), SUM(payment_value)). Queried after each update; all rows "
        "must read PASS."
    ),
)
def gold_validation_results():
    d_customer = spark.read.table(f"{GOLD}.dim_customer")
    d_product = spark.read.table(f"{GOLD}.dim_product")
    d_seller = spark.read.table(f"{GOLD}.dim_seller")
    d_location = spark.read.table(f"{GOLD}.dim_location")
    d_calendar = spark.read.table(f"{GOLD}.dim_calendar")
    f_sales = spark.read.table(f"{GOLD}.fact_sales")
    f_orders = spark.read.table(f"{GOLD}.fact_orders")
    f_payments = spark.read.table(f"{GOLD}.fact_payments")
    f_reviews = spark.read.table(f"{GOLD}.fact_reviews")
    s_items = spark.read.table(f"{SILVER}.order_items")
    s_orders = spark.read.table(f"{SILVER}.orders")
    s_payments = spark.read.table(f"{SILVER}.order_payments")
    s_reviews = spark.read.table(f"{SILVER}.order_reviews")

    frames = [
        # -- Grain preservation (no row multiplication, no silent loss) --------
        _grain_frame(f_sales, s_items, "fact_sales", "silver.order_items"),
        _grain_frame(f_orders, s_orders, "fact_orders", "silver.orders"),
        _grain_frame(f_payments, s_payments, "fact_payments", "silver.order_payments"),
        _grain_frame(f_reviews, s_reviews, "fact_reviews", "silver.order_reviews"),
        # -- Primary key uniqueness -------------------------------------------
        _dup_frame(f_sales, ["order_id", "order_item_id"], "fact_sales"),
        _dup_frame(f_orders, ["order_id"], "fact_orders"),
        _dup_frame(f_payments, ["order_id", "payment_sequential"], "fact_payments"),
        _dup_frame(f_reviews, ["review_id", "order_id"], "fact_reviews"),
        _dup_frame(d_customer, ["customer_id"], "dim_customer"),
        _dup_frame(d_product, ["product_id"], "dim_product"),
        _dup_frame(d_seller, ["seller_id"], "dim_seller"),
        _dup_frame(d_location, ["zip_code_prefix"], "dim_location"),
        _dup_frame(d_calendar, ["date_key"], "dim_calendar"),
        # -- Fact -> dimension FK integrity ----------------------------------
        _fk_frame(f_sales, "customer_key", d_customer, "customer_key", "fact_sales"),
        _fk_frame(f_sales, "product_key", d_product, "product_key", "fact_sales"),
        _fk_frame(f_sales, "seller_key", d_seller, "seller_key", "fact_sales"),
        _fk_frame(f_orders, "customer_key", d_customer, "customer_key", "fact_orders"),
        _fk_frame(f_payments, "customer_key", d_customer, "customer_key", "fact_payments"),
        _fk_frame(f_reviews, "customer_key", d_customer, "customer_key", "fact_reviews"),
        # -- Null critical keys -----------------------------------------------
        _null_keys_frame(f_sales, ["order_id", "order_item_id", "customer_key",
                                   "product_key", "seller_key"], "fact_sales"),
        _null_keys_frame(f_orders, ["order_id", "customer_key"], "fact_orders"),
        _null_keys_frame(f_payments, ["order_id", "payment_sequential"], "fact_payments"),
        _null_keys_frame(f_reviews, ["review_id", "order_id", "customer_key"], "fact_reviews"),
        # -- Revenue reconciliation vs Silver (exact decimal equality) --------
        _sumdiff_frame(f_sales, "price", s_items, "price", "fact_sales",
                       "sum_merchandise_revenue_gold_vs_silver"),
        _sumdiff_frame(f_sales, "freight_value", s_items, "freight_value", "fact_sales",
                       "sum_freight_revenue_gold_vs_silver"),
        _sumdiff_frame(f_payments, "payment_value", s_payments, "payment_value",
                       "fact_payments", "sum_payment_value_gold_vs_silver"),
    ]

    # item_total = price + freight internal consistency (no Silver counterpart).
    totals = f_sales.agg(F.sum("item_total").alias("it"),
                         F.sum("price").alias("p"),
                         F.sum("freight_value").alias("fr"))
    frames.append(_frame(totals, "revenue_reconciliation", "fact_sales",
                         "sum_item_total_vs_price_plus_freight",
                         F.concat_ws(" / ", F.col("it").cast("string"),
                                     (F.col("p") + F.col("fr")).cast("string")),
                         F.col("it") == (F.col("p") + F.col("fr"))))

    # Negative-measure guard (0 expected; Silver verified 0 as well).
    neg = f_sales.where("price < 0 OR freight_value < 0 OR item_total < 0") \
        .agg(F.count(F.lit(1)).alias("neg_rows"))
    frames.append(_frame(neg, "non_negative_measures", "fact_sales",
                         "rows_with_negative_values",
                         F.col("neg_rows"), F.col("neg_rows") == 0))

    out = reduce(DataFrame.unionByName, frames)
    return out.select(
        "check_name", "table_name", "metric_name", "metric_value", "status",
        F.current_timestamp().alias("checked_at"),
    )
