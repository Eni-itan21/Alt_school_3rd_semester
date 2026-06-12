-- NULL primary identifiers in src_network_sessions

SELECT COUNT(*) AS null_key_rows
FROM   src_network_sessions
WHERE  CAST(session_date AS DATE) >= '{{ params.t_start }}'::date
  AND  CAST(session_date AS DATE) <  '{{ params.t_end }}'::date
  AND  (session_id IS NULL OR customer_id IS NULL);
