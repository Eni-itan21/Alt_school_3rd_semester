DROP TABLE IF EXISTS agg_user_usage;

CREATE TABLE agg_user_usage AS
SELECT customer_id,
       SUM(data_used_mb)::NUMERIC(14,2)             AS total_data_used_mb,
       AVG(session_duration_sec)::NUMERIC(14,2)     AS avg_session_duration_sec,
       COUNT(*)::BIGINT                             AS total_sessions
FROM   stg_sessions
GROUP  BY customer_id;

CREATE INDEX ix_agg_user_usage_customer ON agg_user_usage (customer_id);
