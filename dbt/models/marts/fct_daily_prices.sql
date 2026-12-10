{{
    config(
        materialized='incremental',
        unique_key=['ticker', 'price_date'],
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns'
    )
}}

-- Fact table, grain = ticker x day. Incremental with a 3-day look-back so re-read / corrected
-- candles replace their earlier versions (delete+insert on the unique key) instead of duplicating.
-- LAG() is evaluated over the *full* staging history first and filtered afterwards, so the
-- first row of each increment still gets a correct previous close.
with base as (
    select
        ticker, price_date, open, high, low, close, volume, quote_volume, trade_count,
        taker_buy_quote_volume,
        lag(close) over (partition by ticker order by price_date) as prev_close
    from {{ ref('stg_binance_klines') }}
)

select
    md5(ticker || '|' || cast(price_date as varchar))   as price_key,
    ticker,
    price_date,
    open, high, low, close, prev_close,
    volume, quote_volume, trade_count,
    {{ safe_divide('close', 'prev_close') }} - 1        as daily_return,
    ln({{ safe_divide('close', 'prev_close') }})        as log_return,
    {{ safe_divide('high - low', 'open') }}             as intraday_range_pct,
    {{ safe_divide('taker_buy_quote_volume', 'quote_volume') }} as taker_buy_ratio
from base
{% if is_incremental() %}
where price_date >= (select max(price_date) from {{ this }}) - interval 3 day
{% endif %}
