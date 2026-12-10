-- Is there a day-of-week effect? Mean return per weekday with a t-statistic (|t| > 2 ~ significant).
-- Topics: star-schema join to dim_date, aggregate stats, simple hypothesis-testing arithmetic.
select
    d.day_of_week,
    d.day_name,
    count(*)                                              as n_obs,
    round(avg(p.daily_return) * 100, 3)                   as avg_return_pct,
    round(stddev_samp(p.daily_return) * 100, 3)           as stdev_pct,
    round(avg(p.daily_return)
          / nullif(stddev_samp(p.daily_return) / sqrt(count(*)), 0), 2) as t_stat
from marts.fct_daily_prices p
join marts.dim_date d on d.date_day = p.price_date
where p.daily_return is not null
group by d.day_of_week, d.day_name
order by d.day_of_week;
