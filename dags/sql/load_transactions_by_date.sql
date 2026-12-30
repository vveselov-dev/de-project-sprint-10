DELETE FROM VT261029615224__DWH.transactions
WHERE transaction_dt::DATE = '{process_date}';

INSERT INTO VT261029615224__DWH.transactions
(
    operation_id,
    account_number_from,
    account_number_to,
    currency_code,
    country,
    status,
    transaction_type,
    amount,
    transaction_dt
)
SELECT
    operation_id,
    account_number_from,
    account_number_to,
    currency_code,
    country,
    status,
    transaction_type,
    amount,
    transaction_dt
FROM VT261029615224__STAGING.stg_transactions_raw
WHERE transaction_dt::DATE = '{process_date}';
