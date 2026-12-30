DELETE FROM VT261029615224__DWH.currencies
WHERE date_update::DATE = '{process_date}';

INSERT INTO VT261029615224__DWH.currencies
(
    date_update,
    currency_code,
    currency_code_with,
    currency_with_div
)
SELECT
    date_update,
    currency_code,
    currency_code_with,
    currency_with_div
FROM VT261029615224__STAGING.stg_currency_rates_raw
WHERE date_update::DATE = '{process_date}';
