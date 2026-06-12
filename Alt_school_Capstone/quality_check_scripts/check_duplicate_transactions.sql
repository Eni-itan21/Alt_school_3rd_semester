-- Duplicate transaction_ids in src_billing_transactions

SELECT COUNT(*) AS duplicate_transaction_ids
FROM (
    SELECT transaction_id
    FROM   src_billing_transactions
    WHERE  CAST(transaction_date AS DATE) >= '{{ params.t_start }}'::date
      AND  CAST(transaction_date AS DATE) <  '{{ params.t_end }}'::date
      AND  transaction_id IS NOT NULL
    GROUP  BY transaction_id
    HAVING COUNT(*) > 1
) d;
