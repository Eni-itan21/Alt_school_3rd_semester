SELECT customer_id,
       customer_name,
       country,
       total_revenue,
       total_transactions,
       arpu,
       total_sessions,
       total_data_used_mb,
       customer_since
FROM   `{{ bq_project }}.{{ bq_dataset }}.dw_user_analytics`
ORDER  BY total_revenue DESC
LIMIT  100;
