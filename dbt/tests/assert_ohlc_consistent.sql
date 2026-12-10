-- A candle's high must be >= open/close/low and its low <= open/close/high. Returns violating rows.
select ticker, price_date, open, high, low, close
from {{ ref('fct_daily_prices') }}
where high < greatest(open, close, low) - 1e-9
   or low  > least(open, close, high) + 1e-9
