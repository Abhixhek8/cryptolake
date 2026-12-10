select
    cast(rate_date as date)     as rate_date,
    base_currency,
    quote_currency,
    rate                        as usd_rate,
    _ingested_at
from {{ source('raw', 'fx_rates') }}
qualify row_number() over (
    partition by rate_date, base_currency, quote_currency order by _ingested_at desc
) = 1
