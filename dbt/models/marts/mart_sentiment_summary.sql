-- Does market sentiment say anything about tomorrow's return? Aggregated per Fear & Greed bucket,
-- with a grand-total row ("ALL") produced by ROLLUP.
select
    coalesce(fear_greed_class, 'ALL')                       as fear_greed_class,
    count(*)                                                as days,
    avg(fear_greed_value)                                   as avg_index_value,
    avg(ew_return_next_day)                                 as avg_next_day_ew_return,
    avg(btc_return_next_day)                                as avg_next_day_btc_return,
    avg(case when ew_return_next_day > 0 then 1.0 else 0.0 end) as next_day_win_rate,
    corr(fear_greed_value, ew_return_next_day)              as corr_index_vs_next_day_return
from {{ ref('mart_market_daily') }}
where fear_greed_value is not null
  and ew_return_next_day is not null
group by rollup (fear_greed_class)
order by grouping(fear_greed_class), avg(fear_greed_value)
