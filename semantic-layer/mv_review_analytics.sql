-- Source: Unity Catalog metric view ecommerce_analytics.semantic.mv_review_analytics
-- Retrieved via SHOW CREATE TABLE. Recreate with this CREATE VIEW statement.

CREATE VIEW ecommerce_analytics.semantic.mv_review_analytics (
  `Review Score` COMMENT 'Integer rating from 1 to 5, higher is better.',
  `Review Creation Date` COMMENT 'Day the review was created. NULL for 91 records and preserved as NULL.',
  `Review Creation Month`,
  `Review Creation Year`,
  `Customer City`,
  `Customer State`,
  `Order Purchase Date` COMMENT 'Purchase date of the reviewed order, inherited from Gold. This is not a review event date.',
  `Total Reviews`,
  `Average Review Score` COMMENT 'Mean score over valid scored reviews.',
  `Five-Star Reviews`,
  `One-Star Reviews`,
  `Positive Reviews` COMMENT 'Scores 4 and 5.',
  `Negative Reviews` COMMENT 'Scores 1 and 2. Orders without reviews are never counted here.',
  `Positive Review Percentage` COMMENT 'Positive share of valid scored reviews (0-1 ratio rendered as percent).',
  `Negative Review Percentage` COMMENT 'Negative share of valid scored reviews (0-1 ratio rendered as percent).',
  `Reviews with Missing Timestamps` COMMENT 'Missing data indicator, 91 records. Distinct from missing reviews.')
COMMENT 'Customer satisfaction analytics over the Gold review fact (grain: one row per review record, 99,223 rows). Reviews and orders are not one-to-one, since 769 Gold orders have no review and some orders carry more than one review record. Orders without reviews are absent records and are never classified as negative. Positive reviews are scores 4 and 5, negative are scores 1 and 2, neutral is score 3. Percentages use only valid scored reviews as denominator. 91 review records lack a creation timestamp and appear in Reviews with Missing Timestamps and keep NULL creation dates, so date-based analysis naturally excludes them. Order Purchase Date is the order purchase date inherited from Gold, not a review event date. fact_sales, fact_orders and fact_payments are never joined here.'
WITH METRICS
LANGUAGE YAML
AS
$$
version: 1.1

source: ecommerce_analytics.gold.fact_reviews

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

comment: "Customer satisfaction analytics over the Gold review fact (grain: one row\
  \ per review record, 99,223 rows). Reviews and orders are not one-to-one, since\
  \ 769 Gold orders have no review and some orders carry more than one review record.\
  \ Orders without reviews are absent records and are never classified as negative.\
  \ Positive reviews are scores 4 and 5, negative are scores 1 and 2, neutral is score\
  \ 3. Percentages use only valid scored reviews as denominator. 91 review records\
  \ lack a creation timestamp and appear in Reviews with Missing Timestamps and keep\
  \ NULL creation dates, so date-based analysis naturally excludes them. Order Purchase\
  \ Date is the order purchase date inherited from Gold, not a review event date.\
  \ fact_sales, fact_orders and fact_payments are never joined here."

dimensions:
  - name: Review Score
    expr: review_score
    comment: "Integer rating from 1 to 5, higher is better."

  - name: Review Creation Date
    expr: "DATE_TRUNC('day', review_creation_date)"
    comment: Day the review was created. NULL for 91 records and preserved as NULL.
    format:
      type: date
      date_format: year_month_day

  - name: Review Creation Month
    expr: "DATE_TRUNC('month', review_creation_date)"
    format:
      type: date
      date_format: locale_short_month

  - name: Review Creation Year
    expr: YEAR(review_creation_date)

  - name: Customer City
    expr: "COALESCE(cust_dim.customer_city, cust_dim.loc_dim.city, 'Unknown')"
    synonyms:
      - city

  - name: Customer State
    expr: "COALESCE(cust_dim.loc_dim.state, 'Unknown')"
    synonyms:
      - state
      - region

  - name: Order Purchase Date
    expr: "DATE_TRUNC('day', cal_dim.full_date)"
    comment: "Purchase date of the reviewed order, inherited from Gold. This is not\
      \ a review event date."
    format:
      type: date
      date_format: year_month_day

measures:
  - name: Total Reviews
    expr: COUNT(*)
    synonyms:
      - review count
      - reviews

  - name: Average Review Score
    expr: AVG(review_score)
    comment: Mean score over valid scored reviews.
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - avg score
      - average rating

  - name: Five-Star Reviews
    expr: COUNT(*) FILTER (WHERE review_score = 5)

  - name: One-Star Reviews
    expr: COUNT(*) FILTER (WHERE review_score = 1)

  - name: Positive Reviews
    expr: "COUNT(*) FILTER (WHERE review_score IN (4, 5))"
    comment: Scores 4 and 5.

  - name: Negative Reviews
    expr: "COUNT(*) FILTER (WHERE review_score IN (1, 2))"
    comment: Scores 1 and 2. Orders without reviews are never counted here.

  - name: Positive Review Percentage
    expr: "SUM(CASE WHEN review_score IN (4, 5) THEN 1 ELSE 0 END) / NULLIF(COUNT(review_score),\
      \ 0)"
    comment: Positive share of valid scored reviews (0-1 ratio rendered as percent).
    format:
      type: percentage
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - positive review rate

  - name: Negative Review Percentage
    expr: "SUM(CASE WHEN review_score IN (1, 2) THEN 1 ELSE 0 END) / NULLIF(COUNT(review_score),\
      \ 0)"
    comment: Negative share of valid scored reviews (0-1 ratio rendered as percent).
    format:
      type: percentage
      decimal_places:
        type: exact
        places: 2
    synonyms:
      - negative review rate

  - name: Reviews with Missing Timestamps
    expr: COUNT(*) FILTER (WHERE review_creation_date IS NULL)
    comment: "Missing data indicator, 91 records. Distinct from missing reviews."
    synonyms:
      - missing review timestamps
$$

