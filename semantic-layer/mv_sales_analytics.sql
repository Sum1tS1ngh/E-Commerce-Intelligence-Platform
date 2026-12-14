-- Source: Unity Catalog metric view ecommerce_analytics.semantic.mv_sales_analytics
-- Retrieved via SHOW CREATE TABLE. Recreate with this CREATE VIEW statement.

CREATE VIEW ecommerce_analytics.semantic.mv_sales_analytics (
  `Order Date`,
  `Order Month`,
  `Order Year` COMMENT 'Calendar year of order purchase, integer year for filtering and sorting.',
  `Product Category` COMMENT 'English category. 623 Gold products have none and are labelled Uncategorized, never dropped.',
  Product,
  Seller,
  `Customer City` COMMENT 'Customer city from the customer record, falling back to the zip-prefix modal city. \'Unknown\' when no location data exists.',
  `Customer State` COMMENT 'Brazilian state (UF) of the customer via zip-code prefix. State-level is reliable even where city is modal.',
  `Order Status`,
  `Total Merchandise Revenue`,
  `Total Freight Revenue`,
  `Gross Item Value`,
  `Total Order Items` COMMENT 'One fact row = one order line item. Olist provides no quantity column.',
  `Distinct Orders` COMMENT 'Orders with at least one item row. 775 Gold orders have no items and are excluded by construction.',
  `Average Order Value`,
  `Average Item Value`,
  `Average Freight Value`)
COMMENT 'Sales and revenue analytics over the Gold order-item fact (grain: one row per (order_id, order_item_id), 112,650 rows). Merchandise revenue = SUM(price), freight revenue = SUM(freight_value), gross item value = merchandise + freight. Average Order Value divides gross value by DISTINCT orders, so multi-item orders are never counted twice. fact_payments and fact_reviews are intentionally NOT joined here (payment/review grains differ from the item grain) so item revenue can never be multiplied.'
WITH METRICS
LANGUAGE YAML
AS
$$
version: 1.1

source: ecommerce_analytics.gold.fact_sales

joins:
  - name: product
    source: ecommerce_analytics.gold.dim_product
    "on": source.product_key = product.product_key
    rely:
      at_most_one_match: true
  - name: seller
    source: ecommerce_analytics.gold.dim_seller
    "on": source.seller_key = seller.seller_key
    rely:
      at_most_one_match: true
  - name: customer
    source: ecommerce_analytics.gold.dim_customer
    "on": source.customer_key = customer.customer_key
    joins:
      - name: location
        source: ecommerce_analytics.gold.dim_location
        "on": customer.location_key = location.location_key
        rely:
          at_most_one_match: true
    rely:
      at_most_one_match: true

comment: "Sales and revenue analytics over the Gold order-item fact (grain: one row\
  \ per (order_id, order_item_id), 112,650 rows). Merchandise revenue = SUM(price),\
  \ freight revenue = SUM(freight_value), gross item value = merchandise + freight.\
  \ Average Order Value divides gross value by DISTINCT orders, so multi-item orders\
  \ are never counted twice. fact_payments and fact_reviews are intentionally NOT\
  \ joined here (payment/review grains differ from the item grain) so item revenue\
  \ can never be multiplied."

dimensions:
  - name: Order Date
    expr: "DATE_TRUNC('day', order_purchase_timestamp)"
    format:
      type: date
      date_format: year_month_day

  - name: Order Month
    expr: "DATE_TRUNC('month', order_purchase_timestamp)"
    format:
      type: date
      date_format: locale_short_month
    synonyms:
      - month

  - name: Order Year
    expr: YEAR(order_purchase_timestamp)
    comment: "Calendar year of order purchase, integer year for filtering and sorting."

  - name: Product Category
    expr: "COALESCE(product.product_category_name_english, 'Uncategorized')"
    comment: "English category. 623 Gold products have none and are labelled Uncategorized,\
      \ never dropped."
    synonyms:
      - category

  - name: Product
    expr: product.product_id

  - name: Seller
    expr: seller.seller_id

  - name: Customer City
    expr: "COALESCE(customer.customer_city, customer.location.city, 'Unknown')"
    comment: "Customer city from the customer record, falling back to the zip-prefix\
      \ modal city. 'Unknown' when no location data exists."
    synonyms:
      - city

  - name: Customer State
    expr: "COALESCE(customer.location.state, 'Unknown')"
    comment: Brazilian state (UF) of the customer via zip-code prefix. State-level
      is reliable even where city is modal.
    synonyms:
      - state
      - region

  - name: Order Status
    expr: order_status

measures:
  - name: Total Merchandise Revenue
    expr: SUM(price)
    format:
      type: currency
      currency_code: BRL
      abbreviation: compact
    synonyms:
      - revenue
      - sales
      - merchandise value

  - name: Total Freight Revenue
    expr: SUM(freight_value)
    format:
      type: currency
      currency_code: BRL
      abbreviation: compact
    synonyms:
      - freight
      - shipping revenue

  - name: Gross Item Value
    expr: MEASURE(`Total Merchandise Revenue`) + MEASURE(`Total Freight Revenue`)
    format:
      type: currency
      currency_code: BRL
      abbreviation: compact
    synonyms:
      - gross value
      - total item value

  - name: Total Order Items
    expr: COUNT(*)
    comment: One fact row = one order line item. Olist provides no quantity column.
    synonyms:
      - item count
      - units

  - name: Distinct Orders
    expr: COUNT(DISTINCT order_id)
    comment: Orders with at least one item row. 775 Gold orders have no items and
      are excluded by construction.
    synonyms:
      - order count
      - number of orders

  - name: Average Order Value
    expr: MEASURE(`Gross Item Value`) / MEASURE(`Distinct Orders`)
    format:
      type: currency
      currency_code: BRL
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - AOV
      - avg order value

  - name: Average Item Value
    expr: MEASURE(`Total Merchandise Revenue`) / MEASURE(`Total Order Items`)
    format:
      type: currency
      currency_code: BRL
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - average price
      - avg item price

  - name: Average Freight Value
    expr: MEASURE(`Total Freight Revenue`) / MEASURE(`Total Order Items`)
    format:
      type: currency
      currency_code: BRL
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - average shipping cost
      - avg freight
$$

