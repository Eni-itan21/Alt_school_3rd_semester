DROP TABLE IF EXISTS session_buckets;

CREATE TABLE session_buckets AS
SELECT session_id,
       customer_id,
       session_duration_sec,
       CASE
           WHEN session_duration_sec <  60  THEN 'short'
           WHEN session_duration_sec <  300 THEN 'medium'
           ELSE                                  'long'
       END AS bucket
FROM   stg_sessions;

CREATE INDEX ix_session_buckets_customer ON session_buckets (customer_id);
CREATE INDEX ix_session_buckets_bucket   ON session_buckets (bucket);
