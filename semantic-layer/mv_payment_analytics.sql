-- Source: Unity Catalog metric view ecommerce_analytics.semantic.mv_payment_analytics
-- Retrieved via SHOW CREATE TABLE. Recreate with this CREATE VIEW statement.

CREATE VIEW ecommerce_analytics.semantic.mv_payment_analytics (
  `Payment Type` COMMENT 'credit_card, boleto, voucher, debit_card or not_defined.',
  `Payment Sequential` COMMENT 'One-based sequence of a payment within its order. A second payment for the same order starts at 2.',
  `Payment Installments` COMMENT 'Installment count chosen on the payment record. Zero means no installments and is preserved raw.',
  `Purchase Date` COMMENT 'The order purchase date inherited from Gold. There is no payment timestamp in the data, so this is never a payment date.',
  `Purchase Month`,
  `Purchase Year`,
  `Customer City`,
  `Customer State`,
  `All Payment Value` COMMENT 'Fixed global payment value denominator for Payment Value Contribution. Not intended for grouping or display.',
  `Total Payment Value` COMMENT 'Sum of captured payment values. Structurally different from merchandise revenue (freight, taxes and vouchers included).',
  `Total Payment Records` COMMENT 'One row per order-payment sequence.',
  `Distinct Orders with Payments` COMMENT 'One Gold order (99,441 total) has no payment record.',
  `Average Payment Value`,
  `Average Installments` COMMENT 'Mean installment count per payment record, zeros included.',
  `Payment Value Contribution` COMMENT 'Share of the all-payments total value (0-1 ratio rendered as percent). The denominator is fixed, so it stays the global total even when the query filters rows.')
COMMENT 'Payment behaviour analytics over the Gold payment fact (grain: one row per order_id plus payment_sequential, 103,886 rows). The source data contains no payment timestamp, so Purchase Date dimensions come from the order purchase date key inherited in Gold and are always labeled Purchase Date, never Payment Date. Payment value is the amount captured per payment record and differs structurally from merchandise revenue (it includes freight, taxes and vouchers spread across sequential payments), so it must never be compared row-for-row with fact_sales item revenue. Installment values are preserved raw including zero. fact_sales, fact_orders and fact_reviews are never joined here. Payment Value Contribution divides payment value by the all-payments total via a fixed denominator, so it stays the global share even under query filters.'
WITH METRICS
LANGUAGE YAML
AS
$$
version: 1.1

source: ecommerce_analytics.gold.fact_payments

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
  - name: cal_dim
    source: ecommerce_analytics.gold.dim_calendar
    "on": source.purchase_date_key = cal_dim.date_key
    rely:
      at_most_one_match: true

comment: "Payment behaviour analytics over the Gold payment fact (grain: one row per\
  \ order_id plus payment_sequential, 103,886 rows). The source data contains no payment\
  \ timestamp, so Purchase Date dimensions come from the order purchase date key inherited\
  \ in Gold and are always labeled Purchase Date, never Payment Date. Payment value\
  \ is the amount captured per payment record and differs structurally from merchandise\
  \ revenue (it includes freight, taxes and vouchers spread across sequential payments),\
  \ so it must never be compared row-for-row with fact_sales item revenue. Installment\
  \ values are preserved raw including zero. fact_sales, fact_orders and fact_reviews\
  \ are never joined here. Payment Value Contribution divides payment value by the\
  \ all-payments total via a fixed denominator, so it stays the global share even\
  \ under query filters."

dimensions:
  - name: Payment Type
    expr: payment_type
    comment: "credit_card, boleto, voucher, debit_card or not_defined."
    synonyms:
      - payment method

  - name: Payment Sequential
    expr: payment_sequential
    comment: One-based sequence of a payment within its order. A second payment for
      the same order starts at 2.

  - name: Payment Installments
    expr: payment_installments
    comment: Installment count chosen on the payment record. Zero means no installments
      and is preserved raw.

  - name: Purchase Date
    expr: "DATE_TRUNC('day', cal_dim.full_date)"
    comment: "The order purchase date inherited from Gold. There is no payment timestamp\
      \ in the data, so this is never a payment date."
    format:
      type: date
      date_format: year_month_day

  - name: Purchase Month
    expr: "DATE_TRUNC('month', cal_dim.full_date)"
    format:
      type: date
      date_format: locale_short_month
    synonyms:
      - month

  - name: Purchase Year
    expr: YEAR(cal_dim.full_date)

  - name: Customer City
    expr: "COALESCE(cust_dim.customer_city, cust_dim.loc_dim.city, 'Unknown')"
    synonyms:
      - city

  - name: Customer State
    expr: "COALESCE(cust_dim.loc_dim.state, 'Unknown')"
    synonyms:
      - state
      - region

  - name: All Payment Value
    expr: SUM(payment_value) OVER ()
    comment: Fixed global payment value denominator for Payment Value Contribution.
      Not intended for grouping or display.

measures:
  - name: Total Payment Value
    expr: SUM(payment_value)
    comment: "Sum of captured payment values. Structurally different from merchandise\
      \ revenue (freight, taxes and vouchers included)."
    format:
      type: currency
      currency_code: BRL
      abbreviation: compact
    synonyms:
      - payment value
      - total payments

  - name: Total Payment Records
    expr: COUNT(*)
    comment: One row per order-payment sequence.
    synonyms:
      - payment count
      - payments

  - name: Distinct Orders with Payments
    expr: COUNT(DISTINCT order_id)
    comment: "One Gold order (99,441 total) has no payment record."

  - name: Average Payment Value
    expr: MEASURE(`Total Payment Value`) / MEASURE(`Total Payment Records`)
    format:
      type: currency
      currency_code: BRL
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - average payment

  - name: Average Installments
    expr: AVG(payment_installments)
    comment: "Mean installment count per payment record, zeros included."
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - avg installments

  - name: Payment Value Contribution
    expr: MEASURE(`Total Payment Value`) / ANY_VALUE(`All Payment Value`)
    comment: "Share of the all-payments total value (0-1 ratio rendered as percent).\
      \ The denominator is fixed, so it stays the global total even when the query\
      \ filters rows."
    format:
      type: percentage
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - payment share
      - percent of payment value
$$

