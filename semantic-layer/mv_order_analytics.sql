-- Source: Unity Catalog metric view ecommerce_analytics.semantic.mv_order_analytics
-- Retrieved via SHOW CREATE TABLE. Recreate with this CREATE VIEW statement.

CREATE VIEW ecommerce_analytics.semantic.mv_order_analytics (
  `Order ID` COMMENT 'High-cardinality drill-down key, one row per order.',
  `Order Status`,
  `Purchase Date`,
  `Purchase Month`,
  `Purchase Year`,
  `Approval Date` COMMENT 'From the actual order_approved_at timestamp. NULL for 160 orders that were never approved on record.',
  `Approval Month`,
  `Approval Year`,
  `Delivered Carrier Date` COMMENT 'Day the order was handed to the carrier. NULL where the carrier handoff was never recorded.',
  `Actual Delivery Date` COMMENT 'Day of actual customer delivery. NULL for 2,965 orders without a recorded delivery timestamp, preserved as NULL.',
  `Estimated Delivery Date`,
  `Customer City`,
  `Customer State`,
  `Total Orders` COMMENT 'All orders in the Gold order fact.',
  `Delivered Orders` COMMENT 'Confirmed successful deliveries only (delivered status plus valid delivery timestamp). Excludes the 8 delivered-status orders lacking timestamps.',
  `Canceled Orders`,
  `Unavailable Orders`,
  `Average Delivery Time` COMMENT 'Days from purchase to actual customer delivery, averaged only over orders with valid delivery timestamps.',
  `Average Estimated Delivery Time`,
  `Average Delivery Delay` COMMENT 'Actual minus estimated delivery days, valid-timestamp orders only. Negative means delivered early.',
  `On-Time Delivery Percentage` COMMENT 'On-time = delivered on or before the estimated date (delay of zero or less). Denominator is only the orders with valid delivery-delay data (both actual and estimated timestamps).',
  `Orders with Missing Delivery Timestamps` COMMENT 'Missing data indicator, distinct from delivery failure. Includes the 8 delivered-status orders without timestamps.')
COMMENT 'Order status, fulfilment and delivery analytics over the Gold order fact (grain: one row per order_id, 99,441 rows). Delivered Orders counts only CONFIRMED deliveries (delivered status plus a valid delivery timestamp), excluding the 8 delivered-status orders without timestamps. Delivery KPIs (Average Delivery Time, Average Delivery Delay, On-Time Delivery Percentage) use only the 96,476 orders with both actual and estimated delivery timestamps. The Gold is_late_delivery flag is false (not NULL) for the 2,965 orders with no delivery data, so it is never used as an on-time numerator or denominator by itself. Late delivery means delivery_delay_days greater than zero. 2,965 orders (including 8 delivered-status) lack delivery timestamps and appear in Orders with Missing Delivery Timestamps as missing data, not as delivery failures. Six canceled-status orders carry delivery timestamps (delivered then canceled). 160 orders lack approval timestamps and keep NULL approval dates. fact_sales, fact_payments and fact_reviews are never joined here.'
WITH METRICS
LANGUAGE YAML
AS
$$
version: 1.1

source: ecommerce_analytics.gold.fact_orders

joins:
  - name: cust_dim
    source: ecommerce_analytics.gold.dim_customer
    "on": source.customer_key = cust_dim.customer_key
    joins:
      - name: loc_dim
        source: ecommerce_analytics.gold.dim_location
        "on": cust_dim.location_key = loc_dim.location_key
        rely:
          at_most_one_match: true
    rely:
      at_most_one_match: true

comment: "Order status, fulfilment and delivery analytics over the Gold order fact\
  \ (grain: one row per order_id, 99,441 rows). Delivered Orders counts only CONFIRMED\
  \ deliveries (delivered status plus a valid delivery timestamp), excluding the 8\
  \ delivered-status orders without timestamps. Delivery KPIs (Average Delivery Time,\
  \ Average Delivery Delay, On-Time Delivery Percentage) use only the 96,476 orders\
  \ with both actual and estimated delivery timestamps. The Gold is_late_delivery\
  \ flag is false (not NULL) for the 2,965 orders with no delivery data, so it is\
  \ never used as an on-time numerator or denominator by itself. Late delivery means\
  \ delivery_delay_days greater than zero. 2,965 orders (including 8 delivered-status)\
  \ lack delivery timestamps and appear in Orders with Missing Delivery Timestamps\
  \ as missing data, not as delivery failures. Six canceled-status orders carry delivery\
  \ timestamps (delivered then canceled). 160 orders lack approval timestamps and\
  \ keep NULL approval dates. fact_sales, fact_payments and fact_reviews are never\
  \ joined here."

dimensions:
  - name: Order ID
    expr: order_id
    comment: "High-cardinality drill-down key, one row per order."
    synonyms:
      - order

  - name: Order Status
    expr: order_status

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

  - name: Approval Date
    expr: "DATE_TRUNC('day', order_approved_at)"
    comment: From the actual order_approved_at timestamp. NULL for 160 orders that
      were never approved on record.
    format:
      type: date
      date_format: year_month_day

  - name: Approval Month
    expr: "DATE_TRUNC('month', order_approved_at)"
    format:
      type: date
      date_format: locale_short_month

  - name: Approval Year
    expr: YEAR(order_approved_at)

  - name: Delivered Carrier Date
    expr: "DATE_TRUNC('day', order_delivered_carrier_date)"
    comment: Day the order was handed to the carrier. NULL where the carrier handoff
      was never recorded.
    format:
      type: date
      date_format: year_month_day

  - name: Actual Delivery Date
    expr: "DATE_TRUNC('day', order_delivered_customer_date)"
    comment: "Day of actual customer delivery. NULL for 2,965 orders without a recorded\
      \ delivery timestamp, preserved as NULL."
    format:
      type: date
      date_format: year_month_day

  - name: Estimated Delivery Date
    expr: "DATE_TRUNC('day', order_estimated_delivery_date)"
    format:
      type: date
      date_format: year_month_day

  - name: Customer City
    expr: "COALESCE(cust_dim.customer_city, cust_dim.loc_dim.city, 'Unknown')"
    synonyms:
      - city

  - name: Customer State
    expr: "COALESCE(cust_dim.loc_dim.state, 'Unknown')"
    synonyms:
      - state
      - region

measures:
  - name: Total Orders
    expr: COUNT(*)
    comment: All orders in the Gold order fact.
    synonyms:
      - order count
      - number of orders

  - name: Delivered Orders
    expr: COUNT(*) FILTER (WHERE order_status = 'delivered' AND order_delivered_customer_date
      IS NOT NULL)
    comment: Confirmed successful deliveries only (delivered status plus valid delivery
      timestamp). Excludes the 8 delivered-status orders lacking timestamps.
    synonyms:
      - confirmed deliveries

  - name: Canceled Orders
    expr: COUNT(*) FILTER (WHERE order_status = 'canceled')

  - name: Unavailable Orders
    expr: COUNT(*) FILTER (WHERE order_status = 'unavailable')

  - name: Average Delivery Time
    expr: AVG(actual_delivery_days)
    comment: "Days from purchase to actual customer delivery, averaged only over orders\
      \ with valid delivery timestamps."
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - average delivery days
      - avg delivery time

  - name: Average Estimated Delivery Time
    expr: AVG(estimated_delivery_days)
    format:
      type: number
      decimal_places:
        type: exact
        places: 2

  - name: Average Delivery Delay
    expr: AVG(delivery_delay_days)
    comment: "Actual minus estimated delivery days, valid-timestamp orders only. Negative\
      \ means delivered early."
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - average delay

  - name: On-Time Delivery Percentage
    expr: "SUM(CASE WHEN delivery_delay_days <= 0 THEN 1 ELSE 0 END) / NULLIF(COUNT(delivery_delay_days),\
      \ 0)"
    comment: On-time = delivered on or before the estimated date (delay of zero or
      less). Denominator is only the orders with valid delivery-delay data (both actual
      and estimated timestamps).
    format:
      type: percentage
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - OTD
      - on-time rate

  - name: Orders with Missing Delivery Timestamps
    expr: COUNT(*) FILTER (WHERE order_delivered_customer_date IS NULL)
    comment: "Missing data indicator, distinct from delivery failure. Includes the\
      \ 8 delivered-status orders without timestamps."
    synonyms:
      - missing delivery data
$$

