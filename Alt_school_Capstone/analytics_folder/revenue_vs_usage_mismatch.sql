SELECT customer_id,
       customer_name,
       country,
       total_revenue,
       total_data_used_mb,
       total_sessions,
       arpu,
       CASE
           WHEN total_data_used_mb > 5000 AND total_revenue       < 500    THEN 'under_billed'
           WHEN total_revenue      > 10000 AND total_data_used_mb < 50     THEN 'over_billed'
       END AS mismatch_type
FROM   `{{ bq_project }}.{{ bq_dataset }}.dw_user_analytics`
WHERE  (total_data_used_mb > 5000 AND total_revenue        < 500)
   OR  (total_revenue       > 10000 AND total_data_used_mb < 50)
ORDER  BY mismatch_type, total_revenue DESC;
