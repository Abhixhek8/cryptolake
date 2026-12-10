-- Monthly OHLC roll-up per coin, with best/worst day and annualised volatility.
-- arg_min/arg_max pick the open of the first day and the close of the last day of each month.
select
    p.ticker,
    d.month_start,
    d.year_month,
    arg_min(p.open, p.price_date)                           as month_open,
    arg_max(p.close, p.price_date)                          as month_close,
    arg_max(p.close, p.price_date) / arg_min(p.open, p.price_date) - 1 as month_return,
    max(p.high)                                             as month_high,
    min(p.low)                                              as month_low,
    sum(p.quote_volume)                                     as total_quote_volume_usd,
    stddev_samp(p.log_return) * sqrt(365)                   as volatility_ann,
    max(p.daily_return)                                     as best_day_return,
    arg_max(p.price_date, p.daily_return)                   as best_day,
    min(p.daily_return)                                     as worst_day_return,
    arg_min(p.price_date, p.daily_return)                   as worst_day,
    count(*)                                                as days_observed,
    count(*) = day(last_day(d.month_start))                 as is_complete_month
from {{ ref('fct_daily_prices') }} p
join {{ ref('dim_date') }} d on d.date_day = p.price_date
group by p.ticker, d.month_start, d.year_month
