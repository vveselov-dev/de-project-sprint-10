CREATE TABLE IF NOT EXISTS VT261029615224__DWH.transactions
(
    operation_id        VARCHAR(36) NOT NULL,
    account_number_from INT,
    account_number_to   INT,
    currency_code       INT,
    country             VARCHAR(100),
    status              VARCHAR(30),
    transaction_type    VARCHAR(50),
    amount              INT,
    transaction_dt      TIMESTAMP
)
ORDER BY transaction_dt, operation_id
SEGMENTED BY HASH(transaction_dt, operation_id) ALL NODES
PARTITION BY transaction_dt::DATE;


CREATE TABLE IF NOT EXISTS VT261029615224__DWH.currencies
(
    date_update         TIMESTAMP NOT NULL,
    currency_code       INT NOT NULL,
    currency_code_with  INT NOT NULL,
    currency_with_div   NUMERIC(18, 8)
)
ORDER BY date_update, currency_code, currency_code_with
SEGMENTED BY HASH(date_update, currency_code) ALL NODES
PARTITION BY date_update::DATE;
