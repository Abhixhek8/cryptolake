-- Prices converted to INR / EUR. FX only exists on business days, so each crypto day (incl.
-- weekends) is matched to the latest rate on or before it with an ASOF join - the standard
-- "forward-fill" pattern for mixed-frequency time series.
select
    p.ticker,
    p.price_date,
    p.close                             as close_usd,
    fx.rate_date                        as fx_rate_date,
    cast(p.price_date - fx.rate_date as integer) as fx_staleness_days,
    fx.usd_inr,
    fx.usd_eur,
    p.close * fx.usd_inr                as close_inr,
    p.close * fx.usd_eur                as close_eur
from {{ ref('fct_daily_prices') }} p
asof left join {{ ref('int_fx_daily') }} fx
    on p.price_date >= fx.rate_date
