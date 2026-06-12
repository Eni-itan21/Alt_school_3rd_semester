-- Duplicate session_ids in src_network_sessions

SELECT COUNT(*) AS duplicate_session_ids
FROM (
    SELECT session_id
    FROM   src_network_sessions
    WHERE  CAST(session_date AS DATE) >= '{{ params.t_start }}'::date
      AND  CAST(session_date AS DATE) <  '{{ params.t_end }}'::date
      AND  session_id IS NOT NULL
    GROUP  BY session_id
    HAVING COUNT(*) > 1
) d;
