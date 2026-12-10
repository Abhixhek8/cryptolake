{{ config(severity='warn') }}
-- Prices are converted using the latest ECB rate on/before the price date (weekends carry Friday's
-- rate). More than 5 days of carry means the FX feed has stalled.
select ticker, price_date, fx_rate_date, fx_staleness_days
from {{ ref('mart_prices_fx') }}
where fx_staleness_days > 5
