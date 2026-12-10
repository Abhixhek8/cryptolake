-- One row per day for the whole market: volume, breadth, equal-weighted return, BTC, and sentiment.
-- LEAD() adds the *next* day's return so sentiment can be analysed as a predictor.
with daily as (
    select
        price_date,
        count(*)                                            as coins_tracked,
        sum(quote_volume)                                   as total_quote_volume_usd,
        avg(daily_return)                                   as ew_return,
        count(*) filter (where daily_return > 0)            as advancers,
        count(*) filter (where daily_return < 0)            as decliners,
        max(close) filter (where ticker = 'BTC')            as btc_close,
        max(daily_return) filter (where ticker = 'BTC')     as btc_return
    from {{ ref('fct_daily_prices') }}
    group by price_date
)

select
    d.price_date,
    d.coins_tracked,
    d.total_quote_volume_usd,
    d.ew_return,
    d.advancers,
    d.decliners,
    d.advancers * 1.0 / nullif(d.advancers + d.decliners, 0) as breadth_pct,
    d.btc_close,
    d.btc_return,
    f.fear_greed_value,
    f.fear_greed_class,
    lead(d.ew_return)  over (order by d.price_date)         as ew_return_next_day,
    lead(d.btc_return) over (order by d.price_date)         as btc_return_next_day
from daily d
left join {{ ref('stg_fear_greed') }} f on f.index_date = d.price_date
