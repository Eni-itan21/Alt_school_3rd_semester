DELETE FROM stg_sessions
WHERE  session_date >= '{{ params.t_start }}'::date
  AND  session_date <  '{{ params.t_end }}'::date;

INSERT INTO stg_sessions (
    session_id,
    customer_id,
    start_time,
    end_time,
    data_used_mb,
    session_date,
    session_duration_sec
)
SELECT session_id,
       customer_id,
       start_time_ts                                                   AS start_time,
       end_time_ts                                                     AS end_time,
       COALESCE(data_used_mb, 0)                                       AS data_used_mb,
       CAST(session_date AS DATE)                                      AS session_date,
       CASE
           WHEN end_time_ts IS NULL
             OR start_time_ts IS NULL
             OR end_time_ts <= start_time_ts THEN 0
           ELSE EXTRACT(EPOCH FROM (end_time_ts - start_time_ts))::INT
       END                                                             AS session_duration_sec
FROM (
    SELECT s.session_id,
           s.customer_id,
           s.session_date,
           s.data_used_mb,
           CAST(NULLIF(s.start_time, '') AS TIMESTAMP) AS start_time_ts,
           CAST(NULLIF(s.end_time,   '') AS TIMESTAMP) AS end_time_ts,
           ROW_NUMBER() OVER (
               PARTITION BY s.session_id
               ORDER BY     CAST(NULLIF(s.end_time, '') AS TIMESTAMP) DESC NULLS LAST
           ) AS rn
    FROM   src_network_sessions s
    WHERE  CAST(s.session_date AS DATE) >= '{{ params.t_start }}'::date
      AND  CAST(s.session_date AS DATE) <  '{{ params.t_end }}'::date
      AND  s.session_id  IS NOT NULL
      AND  s.customer_id IS NOT NULL
) ranked
WHERE rn = 1;
