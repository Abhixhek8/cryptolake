{{ config(severity='warn') }}
-- Daily series should be continuous per coin. Gaps are warned (exchange outages happen), not fatal.
select ticker, prev_date, price_date
from (
    select ticker, price_date,
           lag(price_date) over (partition by ticker order by price_date) as prev_date
    from {{ ref('fct_daily_prices') }}
)
where date_diff('day', prev_date, price_date) > 1
