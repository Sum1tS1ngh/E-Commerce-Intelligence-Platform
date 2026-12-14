-- Source: Unity Catalog metric view ecommerce_analytics.semantic.mv_customer_analytics
-- Retrieved via SHOW CREATE TABLE. Recreate with this CREATE VIEW statement.

CREATE VIEW ecommerce_analytics.semantic.mv_customer_analytics (
  `Customer ID` COMMENT 'Order-linked Olist customer reference, one per order. NOT a unique individual identity.',
  `Customer City` COMMENT 'Falls back to the zip-prefix modal city, then to the Unknown bucket when the customer record has no city and no location.',
  `Customer State` COMMENT 'Brazilian state (UF) via zip-code prefix. State-level is reliable even where city is modal.',
  `Purchase Date`,
  `Purchase Month`,
  `Purchase Year`,
  `Order Status`,
  `Total Customer Records` COMMENT 'Order-linked customer records with at least one purchased item. NOT unique individuals, whose count is unknowable while customer_unique_id is 100% NULL.',
  `Total Orders` COMMENT 'Orders with at least one item row. 775 Gold orders have no items.',
  `Total Customer Revenue` COMMENT 'Gross item-based revenue (merchandise plus freight) attributable to those customers. Payment-based totals live in mv_payment_analytics.',
  `Average Customer Spending` COMMENT 'Gross revenue per order-linked customer record. Because customer_id is 1:1 with orders this equals Average Order Value under current data.')
COMMENT 'Customer purchasing intelligence over the Gold order-item fact. IMPORTANT LIMITATION: customer_unique_id is 100% NULL in the Gold customer dimension and customer_id is strictly 1:1 with order_id, so every measure here counts ORDER-LINKED CUSTOMER RECORDS, never unique individuals. Repeat-customer, retention and lifetime-value metrics are intentionally NOT defined because they cannot be computed from this data. Revenue is item-based (price + freight). fact_payments and fact_reviews are never joined here.'
WITH METRICS
LANGUAGE YAML
AS
$$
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
        rely:
          at_most_one_match: true
    rely:
      at_most_one_match: true

comment: "Customer purchasing intelligence over the Gold order-item fact. IMPORTANT\
  \ LIMITATION: customer_unique_id is 100% NULL in the Gold customer dimension and\
  \ customer_id is strictly 1:1 with order_id, so every measure here counts ORDER-LINKED\
  \ CUSTOMER RECORDS, never unique individuals. Repeat-customer, retention and lifetime-value\
  \ metrics are intentionally NOT defined because they cannot be computed from this\
  \ data. Revenue is item-based (price + freight). fact_payments and fact_reviews\
  \ are never joined here."

dimensions:
  - name: Customer ID
    expr: customer_id
    comment: "Order-linked Olist customer reference, one per order. NOT a unique individual\
      \ identity."

  - name: Customer City
    expr: "COALESCE(customer.customer_city, customer.location.city, 'Unknown')"
    comment: "Falls back to the zip-prefix modal city, then to the Unknown bucket\
      \ when the customer record has no city and no location."
    synonyms:
      - city

  - name: Customer State
    expr: "COALESCE(customer.location.state, 'Unknown')"
    comment: Brazilian state (UF) via zip-code prefix. State-level is reliable even
      where city is modal.
    synonyms:
      - state
      - region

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

  - name: Order Status
    expr: order_status

measures:
  - name: Total Customer Records
    expr: COUNT(DISTINCT customer_id)
    comment: "Order-linked customer records with at least one purchased item. NOT\
      \ unique individuals, whose count is unknowable while customer_unique_id is\
      \ 100% NULL."
    synonyms:
      - customer count
      - customers
      - buyers

  - name: Total Orders
    expr: COUNT(DISTINCT order_id)
    comment: Orders with at least one item row. 775 Gold orders have no items.
    synonyms:
      - order count
      - number of orders

  - name: Total Customer Revenue
    expr: SUM(price) + SUM(freight_value)
    comment: Gross item-based revenue (merchandise plus freight) attributable to those
      customers. Payment-based totals live in mv_payment_analytics.
    format:
      type: currency
      currency_code: BRL
      abbreviation: compact
    synonyms:
      - customer revenue
      - revenue

  - name: Average Customer Spending
    expr: MEASURE(`Total Customer Revenue`) / MEASURE(`Total Customer Records`)
    comment: Gross revenue per order-linked customer record. Because customer_id is
      1:1 with orders this equals Average Order Value under current data.
    format:
      type: currency
      currency_code: BRL
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - average customer spend
      - revenue per customer
$$

