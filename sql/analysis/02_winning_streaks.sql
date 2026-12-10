-- Longest run of consecutive up-days per coin: the classic "gaps and islands" technique.
-- row_number() over the whole series minus row_number() within each (up/down) group is constant
-- inside a run, so it labels each island.
with flagged as (
    select ticker, price_date, daily_return > 0 as is_up
    from marts.fct_daily_prices
    where daily_return is not null
),
labelled as (
    select *,
           row_number() over (partition by ticker order by price_date)
         - row_number() over (partition by ticker, is_up order by price_date) as island
    from flagged
),
streaks as (
    select ticker, is_up, island,
           min(price_date) as start_date, max(price_date) as end_date, count(*) as length
    from labelled
    group by ticker, is_up, island
),
ranked as (
    select *, row_number() over (partition by ticker order by length desc, start_date) as rn
    from streaks
    where is_up
)
select ticker, start_date, end_date, length as longest_up_streak_days
from ranked
where rn = 1
order by longest_up_streak_days desc;
