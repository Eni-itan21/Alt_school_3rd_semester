CREATE TABLE stg_billing (
    transaction_id   TEXT          PRIMARY KEY,
    customer_id      TEXT          NOT NULL,
    amount           NUMERIC(14,2) NOT NULL DEFAULT 0,
    transaction_date TIMESTAMP     NOT NULL,
    loaded_at        TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE  stg_sessions (
    session_id            TEXT          PRIMARY KEY,
    customer_id           TEXT          NOT NULL,
    start_time            TIMESTAMP,
    end_time              TIMESTAMP,
    data_used_mb          NUMERIC(14,2) NOT NULL DEFAULT 0,
    session_date          DATE          NOT NULL,
    session_duration_sec  INTEGER       NOT NULL DEFAULT 0,
    loaded_at             TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE stg_customers (
    customer_id   TEXT      PRIMARY KEY,
    name          TEXT,
    email         TEXT,
    country       TEXT      NOT NULL DEFAULT 'Nigeria',
    created_at    TIMESTAMP,
    loaded_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);