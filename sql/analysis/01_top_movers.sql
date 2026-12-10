-- Latest-day gainers and losers using RANK() window functions.
-- Topics: QUALIFY, window over (), RANK, conditional ordering.
with latest as (
    select ticker, price_date, close, daily_return, return_7d, rsi_14, volume_zscore_30d
    from marts.fct_daily_metrics
    qualify price_date = max(price_date) over ()
)
select
    ticker, price_date, round(close, 4) as close,
    round(daily_return * 100, 2) as day_pct,
    round(return_7d * 100, 2)    as week_pct,
    round(rsi_14, 1)             as rsi_14,
    rank() over (order by daily_return desc) as gainer_rank,
    rank() over (order by daily_return asc)  as loser_rank
from latest
order by gainer_rank;
