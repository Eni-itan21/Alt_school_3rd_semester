-- Quarantine table insert

INSERT INTO quarantine (record_json, source, detected_at)
SELECT to_jsonb(t.*), 'billing_transactions', CURRENT_TIMESTAMP
FROM   src_billing_transactions t
WHERE  CAST(transaction_date AS DATE) >= '{{ params.t_start }}'::date
  AND  CAST(transaction_date AS DATE) <  '{{ params.t_end }}'::date
  AND  (transaction_id IS NULL OR customer_id IS NULL);

INSERT INTO quarantine (record_json, source, detected_at)
SELECT to_jsonb(t.*), 'billing_transactions', CURRENT_TIMESTAMP
FROM (
    SELECT t.*,
           ROW_NUMBER() OVER (PARTITION BY transaction_id
                              ORDER BY     CAST(transaction_date AS TIMESTAMP) DESC) AS rn
    FROM   src_billing_transactions t
    WHERE  CAST(transaction_date AS DATE) >= '{{ params.t_start }}'::date
      AND  CAST(transaction_date AS DATE) <  '{{ params.t_end }}'::date
      AND  transaction_id IS NOT NULL
) t
WHERE rn > 1;

INSERT INTO quarantine (record_json, source, detected_at)
SELECT to_jsonb(t.*), 'network_sessions', CURRENT_TIMESTAMP
FROM   src_network_sessions t
WHERE  CAST(session_date AS DATE) >= '{{ params.t_start }}'::date
  AND  CAST(session_date AS DATE) <  '{{ params.t_end }}'::date
  AND  (session_id IS NULL OR customer_id IS NULL);

INSERT INTO quarantine (record_json, source, detected_at)
SELECT to_jsonb(t.*), 'network_sessions', CURRENT_TIMESTAMP
FROM (
    SELECT t.*,
           ROW_NUMBER() OVER (PARTITION BY session_id
                              ORDER BY     CAST(end_time AS TIMESTAMP) DESC NULLS LAST) AS rn
    FROM   src_network_sessions t
    WHERE  CAST(session_date AS DATE) >= '{{ params.t_start }}'::date
      AND  CAST(session_date AS DATE) <  '{{ params.t_end }}'::date
      AND  session_id IS NOT NULL
) t
WHERE rn > 1;

INSERT INTO quarantine (record_json, source, detected_at)
SELECT to_jsonb(c.*), 'customers', CURRENT_TIMESTAMP
FROM   src_customers c
WHERE  c.customer_id IS NULL;
