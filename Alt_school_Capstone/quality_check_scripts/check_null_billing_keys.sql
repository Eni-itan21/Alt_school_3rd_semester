-- NULL primary identifiers in src_billing_transactions

SELECT COUNT(*) AS null_key_rows
FROM   src_billing_transactions
WHERE  CAST(transaction_date AS DATE) >= '{{ params.t_start }}'::date
  AND  CAST(transaction_date AS DATE) <  '{{ params.t_end }}'::date
  AND  (transaction_id IS NULL OR customer_id IS NULL);
