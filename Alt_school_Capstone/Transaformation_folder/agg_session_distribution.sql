DROP TABLE IF EXISTS agg_session_distribution;

CREATE TABLE agg_session_distribution AS
SELECT customer_id,
       COUNT(*) FILTER (WHERE bucket = 'short')  ::BIGINT AS short_sessions,
       COUNT(*) FILTER (WHERE bucket = 'medium') ::BIGINT AS medium_sessions,
       COUNT(*) FILTER (WHERE bucket = 'long')   ::BIGINT AS long_sessions
FROM   session_buckets
GROUP  BY customer_id;

CREATE INDEX ix_agg_session_distribution_customer
    ON agg_session_distribution (customer_id);