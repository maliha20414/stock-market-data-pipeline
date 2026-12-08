
WITH stock_candles AS (

    SELECT
        symbol,
        candle_time,
        candle_open,
        candle_high,
        candle_low,
        candle_close,
        trend_line
    FROM {{ ref('gold_candlestick') }}

),

final AS (

    SELECT
        ds.stock_key,
        dd.date_key,

        sc.symbol,

        sc.candle_open,
        sc.candle_high,
        sc.candle_low,
        sc.candle_close,
        sc.trend_line

    FROM stock_candles sc

    INNER JOIN {{ ref('dim_stock') }} ds
        ON sc.symbol = ds.symbol

    INNER JOIN {{ ref('dim_date') }} dd
        ON CAST(sc.candle_time AS DATE) = dd.full_date

)

SELECT *
FROM final
