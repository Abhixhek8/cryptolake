-- One row per coin per snapshot day (latest ingestion wins if a day was snapshotted twice).
select
    cast(snapshot_date as date)     as snapshot_date,
    coin_id,
    upper(symbol)                   as ticker,
    name,
    current_price                   as price_usd,
    market_cap                      as market_cap_usd,
    market_cap_rank,
    total_volume                    as volume_24h_usd,
    circulating_supply,
    ath                             as ath_usd,
    price_change_percentage_24h     as price_change_pct_24h,
    _ingested_at
from {{ source('raw', 'coin_markets') }}
qualify row_number() over (
    partition by coin_id, snapshot_date order by _ingested_at desc
) = 1
