DROP TABLE IF EXISTS agg_arpu;

CREATE TABLE agg_arpu AS
SELECT customer_id,
       COALESCE(
           SUM(amount) / NULLIF(COUNT(DISTINCT DATE_TRUNC('month', transaction_date)), 0),
           0
       )::NUMERIC(14,2) AS arpu
FROM   stg_billing
GROUP  BY customer_id;

CREATE INDEX ix_agg_arpu_customer ON agg_arpu (customer_id);