
-- Sprint 10: create raw tables in Staging layer
-- Source: Practicum sample CSV files

CREATE TABLE IF NOT EXISTS VT261029615224__STAGING.stg_transactions_raw
(
    operation_id        VARCHAR(36),
    account_number_from BIGINT,
    account_number_to   BIGINT,
    currency_code       INT,
    country             VARCHAR(100),
    status              VARCHAR(30),
    transaction_type    VARCHAR(50),
    amount              BIGINT,
    transaction_dt      TIMESTAMP,
    load_dttm           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file         VARCHAR(255)
);

CREATE TABLE IF NOT EXISTS VT261029615224__STAGING.stg_currency_rates_raw
(
    date_update         TIMESTAMP,
    currency_code       INT,
    currency_code_with  INT,
    currency_with_div   NUMERIC(18, 8),
    load_dttm           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_file         VARCHAR(255)
);
