-- Worst drawdown episodes per coin. An "episode" = the period spent below one all-time-high level
-- (running_ath is constant until a new high is set).
-- Topics: grouping on a window-derived key, arg_min, ranking inside groups.
with episodes as (
    select
        ticker,
        running_ath                              as peak_price,
        min(price_date)                          as underwater_from,
        max(price_date)                          as underwater_to,
        min(drawdown)                            as max_drawdown,
        arg_min(price_date, drawdown)            as trough_date,
        count(*)                                 as days_underwater
    from marts.fct_daily_metrics
    where drawdown < 0
    group by ticker, running_ath
),
ranked as (
    select *, row_number() over (partition by ticker order by max_drawdown) as rn
    from episodes
)
select ticker, peak_price, underwater_from, trough_date, underwater_to,
       round(max_drawdown * 100, 1) as max_drawdown_pct, days_underwater
from ranked
where rn <= 2
order by ticker, rn;
