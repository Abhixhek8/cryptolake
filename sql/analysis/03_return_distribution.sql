-- Distribution of daily returns and a historical Value-at-Risk (95%) per coin.
-- Topics: quantile_cont, skewness, kurtosis (fat tails), aggregate statistics.
select
    ticker,
    count(*)                                         as n_days,
    round(avg(daily_return) * 100, 3)                as mean_pct,
    round(stddev_samp(daily_return) * 100, 3)        as stdev_pct,
    round(quantile_cont(daily_return, 0.05) * 100, 2) as var_95_pct,   -- 5th percentile = 1-day 95% VaR
    round(quantile_cont(daily_return, 0.50) * 100, 3) as median_pct,
    round(quantile_cont(daily_return, 0.95) * 100, 2) as p95_pct,
    round(skewness(daily_return), 2)                 as skew,
    round(kurtosis(daily_return), 2)                 as excess_kurtosis
from marts.fct_daily_prices
where daily_return is not null
group by ticker
order by stdev_pct desc;
