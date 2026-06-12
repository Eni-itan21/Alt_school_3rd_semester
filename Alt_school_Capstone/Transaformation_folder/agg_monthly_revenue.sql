DROP TABLE IF EXISTS agg_monthly_revenue;

CREATE TABLE agg_monthly_revenue AS
SELECT customer_id,
       DATE_TRUNC('month', transaction_date)::DATE  AS month_start,
       SUM(amount)::NUMERIC(14,2)                   AS total_revenue
FROM   stg_billing
GROUP  BY customer_id, DATE_TRUNC('month', transaction_date);

CREATE INDEX ix_agg_monthly_revenue_customer_month
    ON agg_monthly_revenue (customer_id, month_start);