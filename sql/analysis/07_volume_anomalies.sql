-- Days with unusually heavy trading (volume > 3 standard deviations above the 30-day mean).
-- Topics: z-scores built from rolling windows (see fct_daily_metrics), anomaly detection basics.
select ticker, price_date,
       round(close, 4)                as close,
       round(daily_return * 100, 2)   as day_pct,
       round(volume_zscore_30d, 2)    as volume_zscore
from marts.fct_daily_metrics
where volume_zscore_30d > 3
order by volume_zscore_30d desc
limit 20;
