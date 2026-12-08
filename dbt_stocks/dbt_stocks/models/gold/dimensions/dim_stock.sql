
SELECT
    SHA2(UPPER(TRIM(symbol)), 256) AS stock_key,
    UPPER(TRIM(symbol)) AS symbol,
    company_name
FROM {{ ref('stock_metadata') }}
