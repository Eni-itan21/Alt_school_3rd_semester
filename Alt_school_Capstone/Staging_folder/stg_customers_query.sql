INSERT INTO stg_customers (customer_id, name, email, country, created_at)
SELECT customer_id,
       INITCAP(name)                                AS name,
       LOWER(email)                                 AS email,
       COALESCE(NULLIF(TRIM(country), ''), 'Nigeria') AS country,
       CAST(NULLIF(created_at, '') AS TIMESTAMP)    AS created_at
FROM   src_customers
WHERE  customer_id IS NOT NULL
ON CONFLICT (customer_id) DO UPDATE
SET    name       = EXCLUDED.name,
       email      = EXCLUDED.email,
       country    = EXCLUDED.country,
       created_at = EXCLUDED.created_at,
       loaded_at  = CURRENT_TIMESTAMP;
