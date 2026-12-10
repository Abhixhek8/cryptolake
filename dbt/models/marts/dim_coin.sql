-- Coin dimension: static attributes from the seed + current market attributes from the SCD2 snapshot
-- + observed trading span from the fact table.
with seed as (
    select * from {{ ref('coin_reference') }}
),
current_market as (
    select * from {{ ref('snap_coin_markets') }} where dbt_valid_to is null
),
span as (
    select ticker, min(price_date) as first_price_date, max(price_date) as last_price_date,
           count(*) as trading_days
    from {{ ref('fct_daily_prices') }}
    group by ticker
)
select
    md5(s.ticker)               as coin_key,
    s.ticker,
    s.binance_symbol,
    s.coin_id,
    s.name,
    s.category,
    m.market_cap_rank,
    m.market_cap_usd,
    m.circulating_supply,
    m.ath_usd,
    m.snapshot_date             as market_snapshot_date,
    sp.first_price_date,
    sp.last_price_date,
    sp.trading_days
from seed s
left join current_market m on m.coin_id = s.coin_id
left join span sp on sp.ticker = s.ticker
