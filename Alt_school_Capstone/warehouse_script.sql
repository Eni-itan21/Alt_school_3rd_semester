MERGE `{{ bq_project }}.{{ bq_dataset }}.dw_user_analytics` AS T
USING (
    SELECT
        c.customer_id,
        c.name                                                          AS customer_name,
        c.email                                                         AS email,
        c.country                                                       AS country,
        c.created_at                                                    AS customer_since,

        COALESCE(r.total_revenue,        0)                             AS total_revenue,
        COALESCE(r.total_transactions,   0)                             AS total_transactions,

        COALESCE(u.total_data_used_mb,        0)                        AS total_data_used_mb,
        COALESCE(u.avg_session_duration_sec,  0)                        AS avg_session_duration_sec,
        COALESCE(u.total_sessions,            0)                        AS total_sessions,

        COALESCE(a.arpu,                 0)                             AS arpu,

        COALESCE(s.short_sessions,       0)                             AS short_sessions,
        COALESCE(s.medium_sessions,      0)                             AS medium_sessions,
        COALESCE(s.long_sessions,        0)                             AS long_sessions,

        COALESCE(
            SAFE_DIVIDE(u.total_data_used_mb, NULLIF(u.total_sessions, 0)),
            0
        )                                                               AS avg_data_per_session_mb,

        CURRENT_TIMESTAMP()                                             AS last_refreshed_at

    FROM      `{{ bq_project }}.{{ bq_raw_dataset }}.stg_customers`            AS c
    LEFT JOIN `{{ bq_project }}.{{ bq_raw_dataset }}.agg_user_revenue`         AS r ON r.customer_id = c.customer_id
    LEFT JOIN `{{ bq_project }}.{{ bq_raw_dataset }}.agg_user_usage`           AS u ON u.customer_id = c.customer_id
    LEFT JOIN `{{ bq_project }}.{{ bq_raw_dataset }}.agg_arpu`                 AS a ON a.customer_id = c.customer_id
    LEFT JOIN `{{ bq_project }}.{{ bq_raw_dataset }}.agg_session_distribution` AS s ON s.customer_id = c.customer_id
) AS S
ON T.customer_id = S.customer_id

WHEN MATCHED THEN UPDATE SET
    customer_name             = S.customer_name,
    email                     = S.email,
    country                   = S.country,
    customer_since            = S.customer_since,
    total_revenue             = S.total_revenue,
    total_transactions        = S.total_transactions,
    total_data_used_mb        = S.total_data_used_mb,
    avg_session_duration_sec  = S.avg_session_duration_sec,
    total_sessions            = S.total_sessions,
    arpu                      = S.arpu,
    short_sessions            = S.short_sessions,
    medium_sessions           = S.medium_sessions,
    long_sessions             = S.long_sessions,
    avg_data_per_session_mb   = S.avg_data_per_session_mb,
    last_refreshed_at         = S.last_refreshed_at

WHEN NOT MATCHED THEN INSERT (
    customer_id, customer_name, email, country, customer_since,
    total_revenue, total_transactions,
    total_data_used_mb, avg_session_duration_sec, total_sessions,
    arpu,
    short_sessions, medium_sessions, long_sessions,
    avg_data_per_session_mb,
    last_refreshed_at
) VALUES (
    S.customer_id, S.customer_name, S.email, S.country, S.customer_since,
    S.total_revenue, S.total_transactions,
    S.total_data_used_mb, S.avg_session_duration_sec, S.total_sessions,
    S.arpu,
    S.short_sessions, S.medium_sessions, S.long_sessions,
    S.avg_data_per_session_mb,
    S.last_refreshed_at
);
