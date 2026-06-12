DELETE FROM stg_billing
WHERE  transaction_date >= '{{ params.t_start }}'::timestamp
  AND  transaction_date <  '{{ params.t_end }}'::timestamp;

INSERT INTO stg_billing (transaction_id, customer_id, amount, transaction_date)
SELECT transaction_id,
       customer_id,
       COALESCE(amount, 0)                              AS amount,
       CAST(transaction_date AS TIMESTAMP)              AS transaction_date
FROM (
    SELECT s.*,
           ROW_NUMBER() OVER (
               PARTITION BY transaction_id
               ORDER BY     CAST(transaction_date AS TIMESTAMP) DESC
           ) AS rn
    FROM   src_billing_transactions s
    WHERE  CAST(s.transaction_date AS DATE) >= '{{ params.t_start }}'::date
      AND  CAST(s.transaction_date AS DATE) <  '{{ params.t_end }}'::date
      AND  s.transaction_id IS NOT NULL
      AND  s.customer_id    IS NOT NULL
) ranked
WHERE rn = 1;
