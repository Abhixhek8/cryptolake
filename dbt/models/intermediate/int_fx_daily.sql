-- Pivot long FX rows (one per currency) to one row per business day.
select
    rate_date,
    max(usd_rate) filter (where quote_currency = 'INR') as usd_inr,
    max(usd_rate) filter (where quote_currency = 'EUR') as usd_eur
from {{ ref('stg_fx_rates') }}
group by rate_date
