
SELECT
    stock_key,
    date_key,
    COUNT(*) AS row_count
FROM {{ ref('fact_daily_stock') }}
GROUP BY
    stock_key,
    date_key
HAVING COUNT(*) > 1
