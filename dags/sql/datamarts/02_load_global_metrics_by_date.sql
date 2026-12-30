
DELETE FROM VT261029615224__DWH.global_metrics
WHERE date_update = DATE '{process_date}';


INSERT INTO VT261029615224__DWH.global_metrics
(
    date_update,
    currency_from,
    amount_total,
    cnt_transactions,
    avg_transactions_per_account,
    cnt_accounts_make_transactions
)
WITH filtered_transactions AS (
    SELECT
        transaction_dt::DATE AS date_update,
        currency_code AS currency_from,
        account_number_from,
        account_number_to,
        amount
    FROM VT261029615224__DWH.transactions
    WHERE transaction_dt::DATE = DATE '{process_date}'
      AND account_number_from >= 0
      AND account_number_to >= 0
),

converted_transactions AS (
    SELECT
        t.date_update,
        t.currency_from,
        t.account_number_from,
        t.account_number_to,
        t.amount / 100.0 *
            CASE
                WHEN t.currency_from = 420 THEN 1
                ELSE r.currency_with_div
            END AS amount_usd
    FROM filtered_transactions t
    LEFT JOIN VT261029615224__DWH.currencies r
        ON r.date_update::DATE = t.date_update
       AND r.currency_code = 420
       AND r.currency_code_with = t.currency_from
),

account_activity AS (
    SELECT
        date_update,
        currency_from,
        account_number_from AS account_number
    FROM converted_transactions

    UNION

    SELECT
        date_update,
        currency_from,
        account_number_to AS account_number
    FROM converted_transactions
),

account_counts AS (
    SELECT
        date_update,
        currency_from,
        COUNT(DISTINCT account_number) AS cnt_accounts
    FROM account_activity
    GROUP BY
        date_update,
        currency_from
)

SELECT
    t.date_update,
    t.currency_from,
    SUM(t.amount_usd) AS amount_total,
    COUNT(*) AS cnt_transactions,
    COUNT(*)::NUMERIC / NULLIF(a.cnt_accounts, 0)
        AS avg_transactions_per_account,
    a.cnt_accounts AS cnt_accounts_make_transactions
FROM converted_transactions t
JOIN account_counts a
    ON a.date_update = t.date_update
   AND a.currency_from = t.currency_from
GROUP BY
    t.date_update,
    t.currency_from,
    a.cnt_accounts;
