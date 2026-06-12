DROP TABLE IF EXISTS agg_user_revenue;

CREATE TABLE agg_user_revenue AS
SELECT customer_id,
       SUM(amount)::NUMERIC(14,2) AS total_revenue,
       COUNT(*)::BIGINT           AS total_transactions
FROM   stg_billing
GROUP  BY customer_id;

CREATE INDEX ix_agg_user_revenue_customer ON agg_user_revenue (customer_id);