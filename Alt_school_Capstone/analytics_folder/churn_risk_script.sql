SELECT customer_id,
       customer_name,
       country,
       total_revenue,
       total_sessions,
       total_data_used_mb,
       arpu,
       customer_since,
       TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), customer_since, DAY) AS days_since_signup
FROM   `{{ bq_project }}.{{ bq_dataset }}.dw_user_analytics`
WHERE  total_sessions  < 5
  AND  total_revenue   < 1000
  AND  customer_since IS NOT NULL
  AND  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), customer_since, DAY) >= 30
ORDER  BY days_since_signup DESC;
