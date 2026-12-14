-- Source: Unity Catalog metric view ecommerce_analytics.semantic.mv_product_analytics
-- Retrieved via SHOW CREATE TABLE. Recreate with this CREATE VIEW statement.

CREATE VIEW ecommerce_analytics.semantic.mv_product_analytics (
  Product,
  `Product Category` COMMENT 'English category. 623 Gold products have none and are bucketed Uncategorized, never dropped.',
  Seller,
  `Product Weight` COMMENT 'Weight in grams from the Gold product dimension. NULL for 6 sold products.',
  `Product Length` COMMENT 'Length in centimeters. NULL where the source product record lacks dimensions.',
  `Product Height` COMMENT 'Height in centimeters. NULL where the source product record lacks dimensions.',
  `Product Width` COMMENT 'Width in centimeters. NULL where the source product record lacks dimensions.',
  `Product Volume` COMMENT 'Volume in cubic centimeters, derived in Gold as length times height times width. NULL for 18 item rows.',
  `Purchase Date`,
  `Purchase Month`,
  `Purchase Year`,
  `All Products Merchandise Revenue` COMMENT 'Fixed global merchandise revenue denominator for Revenue Contribution. Not intended for grouping or display.',
  `Total Units Sold` COMMENT 'One fact row = one unit sold. Olist provides no quantity column.',
  `Total Merchandise Revenue` COMMENT 'Product price only, freight excluded.',
  `Total Freight Revenue` COMMENT 'Freight charges attributed at the order-item grain. Never joined from another fact table.',
  `Total Product Revenue Including Freight` COMMENT 'Merchandise value plus item-level freight charges.',
  `Average Selling Price` COMMENT 'Mean unit price actually sold, freight excluded.',
  `Distinct Products Sold`,
  `Revenue Contribution` COMMENT 'Share of the all-products merchandise revenue (0-1 ratio rendered as percent). The denominator is fixed, so it stays the global total even when the query filters rows.')
COMMENT 'Product and category performance over the Gold order-item fact (grain: one row per (order_id, order_item_id)). Total Units Sold counts item rows because Olist provides no quantity column. Merchandise Revenue is product price only. Freight Revenue is freight charges attributed at the order-item grain, and Product Revenue Including Freight is merchandise plus that item-level freight. Average Selling Price excludes freight. Revenue Contribution divides merchandise revenue by the all-products merchandise total via a fixed denominator, so it reports each product\'s share of the global total even under query filters. Product ranking is a query-time Top-K pattern (ROW_NUMBER over the measure), not a stored measure. fact_payments and fact_reviews are never joined here so freight can never be double counted. 623 products (1,627 item rows) have no English category and are bucketed Uncategorized. Weight or dimension attributes are NULL for 6 sold products and remain NULL, never fabricated.'
WITH METRICS
LANGUAGE YAML
AS
$$
version: 1.1

source: ecommerce_analytics.gold.fact_sales

joins:
  - name: product_dim
    source: ecommerce_analytics.gold.dim_product
    "on": source.product_key = product_dim.product_key
    rely:
      at_most_one_match: true
  - name: seller_dim
    source: ecommerce_analytics.gold.dim_seller
    "on": source.seller_key = seller_dim.seller_key
    rely:
      at_most_one_match: true

comment: "Product and category performance over the Gold order-item fact (grain: one\
  \ row per (order_id, order_item_id)). Total Units Sold counts item rows because\
  \ Olist provides no quantity column. Merchandise Revenue is product price only.\
  \ Freight Revenue is freight charges attributed at the order-item grain, and Product\
  \ Revenue Including Freight is merchandise plus that item-level freight. Average\
  \ Selling Price excludes freight. Revenue Contribution divides merchandise revenue\
  \ by the all-products merchandise total via a fixed denominator, so it reports each\
  \ product's share of the global total even under query filters. Product ranking\
  \ is a query-time Top-K pattern (ROW_NUMBER over the measure), not a stored measure.\
  \ fact_payments and fact_reviews are never joined here so freight can never be double\
  \ counted. 623 products (1,627 item rows) have no English category and are bucketed\
  \ Uncategorized. Weight or dimension attributes are NULL for 6 sold products and\
  \ remain NULL, never fabricated."

dimensions:
  - name: Product
    expr: product_dim.product_id
    synonyms:
      - product id

  - name: Product Category
    expr: "COALESCE(product_dim.product_category_name_english, 'Uncategorized')"
    comment: "English category. 623 Gold products have none and are bucketed Uncategorized,\
      \ never dropped."
    synonyms:
      - category

  - name: Seller
    expr: seller_dim.seller_id
    synonyms:
      - seller id

  - name: Product Weight
    expr: product_dim.product_weight_g
    comment: Weight in grams from the Gold product dimension. NULL for 6 sold products.
    synonyms:
      - weight
      - product weight g

  - name: Product Length
    expr: product_dim.product_length_cm
    comment: Length in centimeters. NULL where the source product record lacks dimensions.

  - name: Product Height
    expr: product_dim.product_height_cm
    comment: Height in centimeters. NULL where the source product record lacks dimensions.

  - name: Product Width
    expr: product_dim.product_width_cm
    comment: Width in centimeters. NULL where the source product record lacks dimensions.

  - name: Product Volume
    expr: product_dim.product_volume_cm3
    comment: "Volume in cubic centimeters, derived in Gold as length times height\
      \ times width. NULL for 18 item rows."

  - name: Purchase Date
    expr: "DATE_TRUNC('day', order_purchase_timestamp)"
    format:
      type: date
      date_format: year_month_day

  - name: Purchase Month
    expr: "DATE_TRUNC('month', order_purchase_timestamp)"
    format:
      type: date
      date_format: locale_short_month
    synonyms:
      - month

  - name: Purchase Year
    expr: YEAR(order_purchase_timestamp)

  - name: All Products Merchandise Revenue
    expr: SUM(price) OVER ()
    comment: Fixed global merchandise revenue denominator for Revenue Contribution.
      Not intended for grouping or display.

measures:
  - name: Total Units Sold
    expr: COUNT(*)
    comment: One fact row = one unit sold. Olist provides no quantity column.
    synonyms:
      - units
      - item count
      - quantity sold

  - name: Total Merchandise Revenue
    expr: SUM(price)
    comment: "Product price only, freight excluded."
    format:
      type: currency
      currency_code: BRL
      abbreviation: compact
    synonyms:
      - revenue
      - sales
      - product revenue

  - name: Total Freight Revenue
    expr: SUM(freight_value)
    comment: Freight charges attributed at the order-item grain. Never joined from
      another fact table.
    format:
      type: currency
      currency_code: BRL
      abbreviation: compact
    synonyms:
      - freight
      - shipping revenue

  - name: Total Product Revenue Including Freight
    expr: SUM(price) + SUM(freight_value)
    comment: Merchandise value plus item-level freight charges.
    format:
      type: currency
      currency_code: BRL
      abbreviation: compact
    synonyms:
      - gross product revenue
      - product revenue with freight

  - name: Average Selling Price
    expr: MEASURE(`Total Merchandise Revenue`) / MEASURE(`Total Units Sold`)
    comment: "Mean unit price actually sold, freight excluded."
    format:
      type: currency
      currency_code: BRL
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - ASP
      - average unit price

  - name: Distinct Products Sold
    expr: COUNT(DISTINCT product_id)
    synonyms:
      - product count
      - products sold

  - name: Revenue Contribution
    expr: MEASURE(`Total Merchandise Revenue`) / ANY_VALUE(`All Products Merchandise
      Revenue`)
    comment: "Share of the all-products merchandise revenue (0-1 ratio rendered as\
      \ percent). The denominator is fixed, so it stays the global total even when\
      \ the query filters rows."
    format:
      type: percentage
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - revenue share
      - percent of total revenue
$$

