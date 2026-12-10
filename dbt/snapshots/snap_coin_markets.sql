{#-
  SCD Type 2: CoinGecko only exposes "right now", so each pipeline run snapshots the latest state.
  dbt adds dbt_valid_from / dbt_valid_to whenever a tracked column (market-cap rank, name) changes,
  preserving the full history of rank changes.
-#}
{% snapshot snap_coin_markets %}
{{
    config(
        schema='snapshots',
        unique_key='coin_id',
        strategy='check',
        check_cols=['market_cap_rank', 'name']
    )
}}

select
    coin_id,
    ticker,
    name,
    market_cap_rank,
    market_cap_usd,
    circulating_supply,
    ath_usd,
    snapshot_date
from {{ ref('stg_coin_markets') }}
qualify row_number() over (partition by coin_id order by snapshot_date desc) = 1

{% endsnapshot %}
