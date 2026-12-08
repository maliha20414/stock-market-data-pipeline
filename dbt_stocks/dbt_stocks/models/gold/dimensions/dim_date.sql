
WITH trading_dates AS (

    SELECT DISTINCT
        CAST(candle_time AS DATE) AS full_date
    FROM {{ ref('gold_candlestick') }}

)

SELECT
    TO_NUMBER(TO_CHAR(full_date, 'YYYYMMDD')) AS date_key,

    full_date,

    YEAR(full_date) AS year,

    QUARTER(full_date) AS quarter,

    MONTH(full_date) AS month_number,

    MONTHNAME(full_date) AS month_name,

    DAY(full_date) AS day_of_month,

    DAYNAME(full_date) AS day_name,

    CASE
        WHEN DAYOFWEEKISO(full_date) IN (6, 7)
        THEN TRUE
        ELSE FALSE
    END AS is_weekend

FROM trading_dates
