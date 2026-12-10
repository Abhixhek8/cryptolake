-- Pairwise correlation of daily log-returns over the trailing 90 days (self-join + CORR aggregate).
with recent as (
    select ticker, price_date, log_return
    from {{ ref('fct_daily_prices') }}
    where log_return is not null
      and price_date > (select max(price_date) from {{ ref('fct_daily_prices') }}) - interval 90 day
)

select
    a.ticker                        as ticker_a,
    b.ticker                        as ticker_b,
    corr(a.log_return, b.log_return) as correlation,
    count(*)                        as n_obs
from recent a
join recent b on a.price_date = b.price_date
group by a.ticker, b.ticker
