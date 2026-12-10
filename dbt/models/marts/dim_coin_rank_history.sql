-- Slowly-changing history of each coin's market-cap rank, straight from the dbt snapshot.
select
    coin_id,
    ticker,
    market_cap_rank,
    cast(dbt_valid_from as date)                         as valid_from,
    cast(dbt_valid_to as date)                           as valid_to,
    dbt_valid_to is null                                 as is_current
from {{ ref('snap_coin_markets') }}
