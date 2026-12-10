-- 90-day annualised Sharpe-style ratio (risk-free rate = 0) with rank and quartile buckets.
-- Topics: CTE, rank(), ntile(), date arithmetic against a dataset-relative "today".
with window_90d as (
    select
        ticker,
        avg(daily_return) / nullif(stddev_samp(daily_return), 0) * sqrt(365) as sharpe_90d,
        sum(ln(1 + daily_return))                                            as log_growth_90d,
        count(*)                                                             as n_days
    from marts.fct_daily_prices
    where price_date > (select max(price_date) from marts.fct_daily_prices) - interval 90 day
    group by ticker
)
select
    ticker,
    round(sharpe_90d, 2)                    as sharpe_90d,
    round((exp(log_growth_90d) - 1) * 100, 1) as return_90d_pct,
    rank()  over (order by sharpe_90d desc) as sharpe_rank,
    ntile(4) over (order by sharpe_90d desc) as quartile,
    n_days
from window_90d
order by sharpe_rank;
