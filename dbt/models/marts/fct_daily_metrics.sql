-- Technical indicators per coin per day, built purely with SQL window functions.
-- Materialised as a full table (rolling windows span history, so it's rebuilt each run;
-- at ~10 coins x ~2k days this takes milliseconds).
with base as (
    select
        ticker, price_date, close, quote_volume, log_return, daily_return,
        case when prev_close is null then null else greatest(close - prev_close, 0) end as gain,
        case when prev_close is null then null else greatest(prev_close - close, 0) end as loss
    from {{ ref('fct_daily_prices') }}
),

windowed as (
    select
        *,
        {{ rolling('avg', 'close', 7) }}                    as sma_7,
        {{ rolling('avg', 'close', 20) }}                   as sma_20,
        {{ rolling('avg', 'close', 50) }}                   as sma_50,
        {{ rolling('avg', 'close', 200) }}                  as sma_200,
        {{ rolling('stddev_samp', 'close', 20) }}           as std_close_20,
        {{ rolling('stddev_samp', 'log_return', 30) }} * sqrt(365) as volatility_30d_ann,
        {{ rolling('avg', 'gain', 14) }}                    as avg_gain_14,
        {{ rolling('avg', 'loss', 14) }}                    as avg_loss_14,
        {{ rolling('avg', 'quote_volume', 30) }}            as avg_quote_volume_30d,
        {{ rolling('stddev_samp', 'quote_volume', 30) }}    as std_quote_volume_30d,
        max(close) over (
            partition by ticker order by price_date rows between unbounded preceding and current row
        )                                                   as running_ath,
        close / lag(close, 7)  over (partition by ticker order by price_date) - 1 as return_7d,
        close / lag(close, 30) over (partition by ticker order by price_date) - 1 as return_30d
    from base
)

select
    ticker,
    price_date,
    close,
    daily_return,
    return_7d,
    return_30d,
    sma_7, sma_20, sma_50, sma_200,
    sma_20 + 2 * std_close_20                               as bollinger_upper,
    sma_20 - 2 * std_close_20                               as bollinger_lower,
    volatility_30d_ann,
    -- RSI(14), Cutler's variant (simple rolling means of gains/losses)
    case
        when avg_loss_14 is null then null
        when avg_loss_14 = 0 then 100
        else 100 - 100 / (1 + avg_gain_14 / avg_loss_14)
    end                                                     as rsi_14,
    running_ath,
    close / running_ath - 1                                 as drawdown,
    (quote_volume - avg_quote_volume_30d) / nullif(std_quote_volume_30d, 0) as volume_zscore_30d,
    case
        when sma_50 is null or sma_200 is null then null
        when sma_50 > sma_200 then 'bullish'
        else 'bearish'
    end                                                     as trend_signal
from windowed
